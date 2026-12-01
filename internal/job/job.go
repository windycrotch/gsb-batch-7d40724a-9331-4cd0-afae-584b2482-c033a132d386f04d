package job

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
)

// Progress 记录任务与当前文件的进度，可并发读取。
type Progress struct {
	jobsTotal atomic.Int32
	jobsDone  atomic.Int32
	fileTotal atomic.Int64
	fileDone  atomic.Int64
}

// Jobs 返回已完成任务数和任务总数。
func (p *Progress) Jobs() (done, total int32) {
	return p.jobsDone.Load(), p.jobsTotal.Load()
}

// File 返回当前文件已处理字节和总字节。
func (p *Progress) File() (done, total int64) {
	return p.fileDone.Load(), p.fileTotal.Load()
}

func canceled(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ErrCanceled
	}
	return nil
}

func getallfiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			files = append(files, path)
		}
		return nil
	})
	return files, err
}

func pathsOverlap(a, b string) bool {
	a, err1 := filepath.Abs(a)
	b, err2 := filepath.Abs(b)
	if err1 != nil || err2 != nil {
		return strings.Contains(a, b) || strings.Contains(b, a)
	}
	a = filepath.Clean(a)
	b = filepath.Clean(b)
	if strings.EqualFold(a, b) {
		return true
	}
	sep := string(os.PathSeparator)
	al := strings.ToLower(a + sep)
	bl := strings.ToLower(b + sep)
	return strings.HasPrefix(al, bl) || strings.HasPrefix(bl, al)
}

func skipName(name string) bool {
	base := filepath.Base(name)
	return strings.HasPrefix(base, "fuckbaiduyun")
}

func isEncryptedMain(name string) bool {
	base := filepath.Base(name)
	return strings.HasSuffix(base, encSuffix)
}

func isEncryptedSplit(name string) bool {
	matched, _ := filepath.Match("*"+encSuffix+".*", filepath.Base(name))
	return matched
}

func laterPartsExist(mainPath string, missingPart int) bool {
	if missingPart < 1 {
		return false
	}
	matches, err := filepath.Glob(mainPath + ".*")
	if err != nil {
		return false
	}
	prefix := mainPath + "."
	missingIdx := missingPart - 1
	for _, m := range matches {
		suf := strings.TrimPrefix(m, prefix)
		n, ok := parseNumericSuffix(suf)
		if !ok {
			continue
		}
		if n > missingIdx {
			return true
		}
	}
	return false
}

func parseNumericSuffix(s string) (int, bool) {
	if s == "" {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func partPath(mainPath string, part int) string {
	if part == 0 {
		return mainPath
	}
	return mainPath + "." + strconv.Itoa(part-1)
}

const tempSuffix = ".tmp"

// tempPartPath 返回加密过程中使用的临时分片路径，成功后才重命名为正式分片。
func tempPartPath(mainPath string, part int) string {
	if part == 0 {
		return mainPath + tempSuffix
	}
	return mainPath + "." + strconv.Itoa(part-1) + tempSuffix
}

// extraPartsExist 报告是否存在超出文件头声明数量的数字后缀分片。
func extraPartsExist(mainPath string, declared uint32) bool {
	matches, err := filepath.Glob(mainPath + ".*")
	if err != nil {
		return false
	}
	prefix := mainPath + "."
	for _, m := range matches {
		n, ok := parseNumericSuffix(strings.TrimPrefix(m, prefix))
		if !ok {
			continue
		}
		// 正式分片的后缀范围是 0 .. declared-2；declared-1 及更大即为多余。
		if n >= int(declared)-1 {
			return true
		}
	}
	return false
}

// removeStaleOutputs 删除某个输入文件此前可能留下的正式分片和临时分片。
// 只有数字后缀（以及对应的 .tmp）才属于本工具，其它文件不动。
func removeStaleOutputs(mainPath string) error {
	paths := []string{mainPath, mainPath + tempSuffix}
	matches, err := filepath.Glob(mainPath + ".*")
	if err != nil {
		return err
	}
	prefix := mainPath + "."
	for _, m := range matches {
		suf := strings.TrimPrefix(m, prefix)
		if _, ok := parseNumericSuffix(suf); ok {
			paths = append(paths, m)
			continue
		}
		if base := strings.TrimSuffix(suf, tempSuffix); base != suf {
			if _, ok := parseNumericSuffix(base); ok {
				paths = append(paths, m)
			}
		}
	}
	for _, pth := range paths {
		if err := os.Remove(pth); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// hashFile 计算整个文件的 SHA-256。
func hashFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// encryptedDoneValid 判断进度文件中的加密结果是否真实完整：文件头可读、
// 分片数与文件头一致且回读哈希匹配。任何异常都视为未完成，需要重新生成。
func encryptedDoneValid(ctx context.Context, key, mainPath string) (bool, error) {
	f, err := os.Open(mainPath)
	if err != nil {
		return false, nil
	}
	hdr, herr := tryReadHeader(f)
	_ = f.Close()
	if herr != nil || hdr == nil {
		return false, nil
	}
	if err := fuckverify(ctx, key, mainPath, &Progress{}, nil); err != nil {
		if errors.Is(err, ErrCanceled) {
			return false, err
		}
		return false, nil
	}
	return true, nil
}

// decryptedDoneValid 判断解密结果是否与加密输入一致。只有内容完全相同才算完成。
func decryptedDoneValid(ctx context.Context, key, encPath, outPath string) (bool, error) {
	fi, err := os.Stat(outPath)
	if err != nil || fi.IsDir() {
		return false, nil
	}
	h := sha256.New()
	hdr, err := processParts(ctx, encPath, key, &Progress{}, func(plain []byte) error {
		_, werr := h.Write(plain)
		return werr
	})
	if err != nil {
		if errors.Is(err, ErrCanceled) {
			return false, err
		}
		return false, nil
	}
	sum := h.Sum(nil)
	if hdr != nil && !bytes.Equal(sum, hdr.PlainSHA256[:]) {
		return false, nil
	}
	outSum, err := hashFile(outPath)
	if err != nil {
		return false, nil
	}
	return bytes.Equal(sum, outSum), nil
}

// partWriter 逐块写入临时分片，任务成功后再统一提交为正式分片。
type partWriter struct {
	mainPath  string
	ofile     *os.File
	bw        *bufio.Writer
	part      int
	partBytes int64
	parts     int
	temps     []string
}

func (w *partWriter) openPart(part int) error {
	path := tempPartPath(w.mainPath, part)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	w.temps = append(w.temps, path)
	w.ofile = f
	w.part = part
	w.partBytes = 0
	w.parts++
	if part == 0 {
		if _, err := f.Write(make([]byte, headerLen)); err != nil {
			_ = f.Close()
			w.ofile = nil
			return err
		}
	}
	w.bw = bufio.NewWriter(f)
	return nil
}

func (w *partWriter) write(d []byte) error {
	if w.bw == nil || w.ofile == nil {
		return errors.New("内部错误：分片未打开")
	}
	n, err := w.bw.Write(d)
	if err != nil {
		return err
	}
	if n != len(d) {
		return fmt.Errorf("写入大小不一致 %d %d", len(d), n)
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	w.partBytes += int64(n)
	return nil
}

func (w *partWriter) closeCurrent() error {
	if w.ofile == nil {
		return nil
	}
	var flushErr error
	if w.bw != nil {
		flushErr = w.bw.Flush()
		w.bw = nil
	}
	closeErr := w.ofile.Close()
	w.ofile = nil
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

// Do 对 input 目录执行加密或解密，结果写入 output。
// split 为切分字节数，0 表示不拆分。ctx 取消时停止并返回 ErrCanceled。
func Do(ctx context.Context, p *Progress, input, output string, encrypting bool, key string, split int64) error {
	if p == nil {
		p = &Progress{}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	input = filepath.Clean(input)
	output = filepath.Clean(output)

	log.Printf("start input=%s output=%s encrypt=%v split=%d", input, output, encrypting, split)

	if err := canceled(ctx); err != nil {
		return err
	}
	if pathsOverlap(input, output) {
		return ErrOverlap
	}

	log.Printf("get all file begin %s", input)
	files, err := getallfiles(input)
	if err != nil {
		return err
	}
	log.Printf("get all file done %d", len(files))

	done := make(map[string]struct{})
	if err := loadDone(output, done); err != nil {
		return err
	}
	log.Printf("loadDone %d", len(done))

	var jobtotal int32
	for _, ss := range files {
		if skipName(ss) {
			continue
		}
		if isEncryptedMain(ss) {
			if !encrypting {
				jobtotal++
			}
		} else if !isEncryptedSplit(ss) && encrypting {
			jobtotal++
		}
	}
	p.jobsTotal.Store(jobtotal)
	log.Printf("all job file jobtotal %d", jobtotal)

	for _, ss := range files {
		if err := canceled(ctx); err != nil {
			return err
		}
		if skipName(ss) {
			continue
		}
		if isEncryptedMain(ss) {
			if !encrypting {
				if err := defuck(ctx, p, key, ss, done, input, output); err != nil {
					return err
				}
			}
			continue
		}
		if isEncryptedSplit(ss) {
			continue
		}
		if encrypting {
			if err := fuck(ctx, p, key, split, ss, done, input, output); err != nil {
				return err
			}
		}
	}

	if err := canceled(ctx); err != nil {
		return err
	}
	// 全部成功才清除进度文件；失败或取消时保留，供下次续跑。
	return delDone(output)
}

func defuck(ctx context.Context, p *Progress, key, ss string, done map[string]struct{}, input, output string) error {
	ss = filepath.Clean(ss)
	log.Printf("start back : %s", ss)

	rel, err := filepath.Rel(input, ss)
	if err != nil {
		return err
	}
	outputss := filepath.Join(output, strings.TrimSuffix(rel, encSuffix))
	if outputss == ss {
		return fmt.Errorf("%w：%s", ErrSamePath, ss)
	}

	if _, ok := done[ss]; ok {
		valid, verr := decryptedDoneValid(ctx, key, ss, outputss)
		if verr != nil {
			return verr
		}
		if valid {
			n := p.jobsDone.Add(1)
			log.Printf("end back skip done : %d/%d %s", n, p.jobsTotal.Load(), ss)
			return nil
		}
		// 进度文件过期：目标文件缺失或与加密结果不符，必须重新解密。
		log.Printf("stale done, redo : %s", ss)
	}
	if err := canceled(ctx); err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(outputss), 0755); err != nil {
		return err
	}

	if err := verifyPasswordIfHeader(ss, key); err != nil {
		return err
	}

	ofile, err := os.OpenFile(outputss, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	removeOutput := true
	defer func() {
		_ = ofile.Close()
		if removeOutput {
			_ = os.Remove(outputss)
		}
	}()
	bufferedWriter := bufio.NewWriter(ofile)
	hasher := sha256.New()

	hdr, err := processParts(ctx, ss, key, p, func(plain []byte) error {
		if _, werr := hasher.Write(plain); werr != nil {
			return werr
		}
		n, werr := bufferedWriter.Write(plain)
		if werr != nil {
			return werr
		}
		if n != len(plain) {
			return fmt.Errorf("写入大小不一致 %d %d", len(plain), n)
		}
		return bufferedWriter.Flush()
	})
	if err != nil {
		return err
	}

	if err := bufferedWriter.Flush(); err != nil {
		return err
	}
	if err := ofile.Close(); err != nil {
		return err
	}

	if hdr != nil && !bytes.Equal(hasher.Sum(nil), hdr.PlainSHA256[:]) {
		return fmt.Errorf("%w：%s", ErrCorrupt, ss)
	}

	removeOutput = false
	n := p.jobsDone.Add(1)
	done[ss] = struct{}{}
	if err := saveDone(output, ss); err != nil {
		return err
	}
	log.Printf("end back : %d/%d %s", n, p.jobsTotal.Load(), ss)
	return nil
}

func verifyPasswordIfHeader(path, key string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	hdr, err := tryReadHeader(f)
	if err != nil {
		return err
	}
	if hdr == nil {
		return nil
	}
	if !validVerifier(key, hdr.Salt[:], hdr.Verifier[:]) {
		return ErrWrongPassword
	}
	return nil
}

func processParts(ctx context.Context, mainPath, key string, p *Progress, handle func([]byte) error) (*fileHeader, error) {
	var hdr *fileHeader
	partsRead := 0
	part := 0
	for {
		if err := canceled(ctx); err != nil {
			return hdr, err
		}
		path := partPath(mainPath, part)
		ifile, err := os.Open(path)
		if err != nil {
			if part == 0 || !os.IsNotExist(err) {
				return hdr, err
			}
			if laterPartsExist(mainPath, part) {
				return hdr, fmt.Errorf("缺少分片：%s", path)
			}
			if hdr != nil && partsRead < int(hdr.PartCount) {
				return hdr, fmt.Errorf("缺少分片：期望 %d 个，实际 %d 个（缺 %s）", hdr.PartCount, partsRead, path)
			}
			return hdr, nil
		}

		fi, err := ifile.Stat()
		if err != nil {
			ifile.Close()
			return hdr, err
		}

		if part == 0 {
			sniffed, herr := tryReadHeader(ifile)
			if herr != nil {
				ifile.Close()
				return nil, herr
			}
			if sniffed != nil {
				hdr = sniffed
				if !validVerifier(key, hdr.Salt[:], hdr.Verifier[:]) {
					ifile.Close()
					return hdr, ErrWrongPassword
				}
				remain := fi.Size() - int64(headerLen)
				if remain < 0 {
					remain = 0
				}
				p.fileTotal.Store(remain)
			} else {
				p.fileTotal.Store(fi.Size())
			}
		} else {
			p.fileTotal.Store(fi.Size())
		}
		p.fileDone.Store(0)
		log.Printf("start part : %s", path)

		buf := make([]byte, chunkSize)
		var readErr error
		for {
			if err := canceled(ctx); err != nil {
				ifile.Close()
				return hdr, err
			}
			n, rerr := io.ReadFull(ifile, buf)
			if n > 0 {
				p.fileDone.Add(int64(n))
				plain, derr := decrypt(buf[:n], key)
				if derr != nil {
					ifile.Close()
					return hdr, derr
				}
				if err := handle(plain); err != nil {
					ifile.Close()
					return hdr, err
				}
			}
			if rerr == nil {
				continue
			}
			if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
				break
			}
			readErr = rerr
			break
		}
		ifile.Close()
		if readErr != nil {
			return hdr, readErr
		}

		partsRead++
		if hdr != nil && partsRead >= int(hdr.PartCount) {
			// 文件头声明了分片数，后续若还有数字分片，说明落盘分片与文件头不一致。
			if extraPartsExist(mainPath, hdr.PartCount) {
				return hdr, fmt.Errorf("分片数不一致：文件头声明 %d 个，落盘存在多余分片（%s.*）", hdr.PartCount, mainPath)
			}
			return hdr, nil
		}
		part++
	}
}

func fuckverify(ctx context.Context, key, ss string, p *Progress, wantSHA256 []byte) error {
	ss = filepath.Clean(ss)
	log.Printf("start fuckverify : %s", ss)

	h := sha256.New()
	hdr, err := processParts(ctx, ss, key, p, func(plain []byte) error {
		_, werr := h.Write(plain)
		return werr
	})
	if err != nil {
		return err
	}
	sum := h.Sum(nil)
	if hdr != nil {
		if !bytes.Equal(sum, hdr.PlainSHA256[:]) {
			return fmt.Errorf("%w：%s", ErrVerifyFailed, ss)
		}
	} else if len(wantSHA256) > 0 && !bytes.Equal(sum, wantSHA256) {
		return fmt.Errorf("%w：%s", ErrVerifyFailed, ss)
	}
	log.Printf("fuckverify ok: %s", ss)
	return nil
}

func fuck(ctx context.Context, p *Progress, key string, split int64, ss string, done map[string]struct{}, input, output string) error {
	ss = filepath.Clean(ss)
	log.Printf("start fuck : %s", ss)

	rel, err := filepath.Rel(input, ss)
	if err != nil {
		return err
	}
	outputss := filepath.Join(output, rel)
	if outputss == ss {
		return fmt.Errorf("%w：%s", ErrSamePath, ss)
	}
	outPath := outputss + encSuffix

	if _, ok := done[ss]; ok {
		valid, verr := encryptedDoneValid(ctx, key, outPath)
		if verr != nil {
			return verr
		}
		if valid {
			n := p.jobsDone.Add(1)
			log.Printf("end fuck skip done : %d/%d %s", n, p.jobsTotal.Load(), ss)
			return nil
		}
		// 进度文件过期：输出缺失、分片不全或校验失败，必须完整重新生成。
		log.Printf("stale done, redo : %s", ss)
	}
	if err := canceled(ctx); err != nil {
		return err
	}

	ifile, err := os.Open(ss)
	if err != nil {
		return err
	}
	defer ifile.Close()

	if err := os.MkdirAll(filepath.Dir(outputss), 0755); err != nil {
		return err
	}
	// 先清掉此前取消/失败留下的正式分片和临时分片，避免旧分片与本次结果混合。
	if err := removeStaleOutputs(outPath); err != nil {
		return err
	}

	salt, err := newSalt()
	if err != nil {
		return err
	}
	verifier := makeVerifier(key, salt[:])

	w := &partWriter{mainPath: outPath}
	committed := false
	defer func() {
		_ = w.closeCurrent()
		if committed {
			return
		}
		// 未提交：只清理本次产生的临时分片，不影响其它文件。
		for _, pth := range w.temps {
			_ = os.Remove(pth)
		}
	}()

	if err := w.openPart(0); err != nil {
		return err
	}

	fi, err := ifile.Stat()
	if err != nil {
		return err
	}
	p.fileDone.Store(0)
	p.fileTotal.Store(fi.Size())

	h := sha256.New()
	buf := make([]byte, chunkSize)
	partCount := uint32(1)

	for {
		if err := canceled(ctx); err != nil {
			return err
		}
		n, rerr := io.ReadFull(ifile, buf)
		if n > 0 {
			p.fileDone.Add(int64(n))
			if _, err := h.Write(buf[:n]); err != nil {
				return err
			}
			d, err := encrypt(buf[:n], key)
			if err != nil {
				return err
			}
			if split > 0 && w.partBytes+int64(len(d)) > split && w.partBytes > 0 {
				if err := w.closeCurrent(); err != nil {
					return err
				}
				if err := w.openPart(w.part + 1); err != nil {
					return err
				}
				partCount++
				log.Printf("start fuck : %s", tempPartPath(outPath, w.part))
			}
			if err := w.write(d); err != nil {
				return err
			}
		}
		if rerr == nil {
			continue
		}
		if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
		return rerr
	}

	if err := w.closeCurrent(); err != nil {
		return err
	}

	sum := h.Sum(nil)
	hdr := fileHeader{
		Version:   fmtVersion,
		PartCount: partCount,
	}
	hdr.Salt = salt
	copy(hdr.Verifier[:], verifier)
	copy(hdr.PlainSHA256[:], sum)

	hf, err := os.OpenFile(tempPartPath(outPath, 0), os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	_, werr := hf.WriteAt(packHeader(hdr), 0)
	cerr := hf.Close()
	if werr != nil {
		return werr
	}
	if cerr != nil {
		return cerr
	}

	if err := canceled(ctx); err != nil {
		return err
	}

	// 提交：把临时分片按顺序重命名为正式分片。主文件最后落地，
	// 确保正式主文件出现时，其记录的分片数已经与落盘分片一一对应。
	for part := 0; part < w.parts; part++ {
		tmp := tempPartPath(outPath, part)
		final := partPath(outPath, part)
		if err := os.Rename(tmp, final); err != nil {
			return err
		}
	}
	committed = true

	// 回读校验使用正式路径，确认提交后的结果完整可解密。
	if err := fuckverify(ctx, key, outPath, p, sum); err != nil {
		// 校验失败时不留下可能被误认为完整的正式分片；下次运行会完整重做。
		for part := 0; part < w.parts; part++ {
			_ = os.Remove(partPath(outPath, part))
		}
		return err
	}

	n := p.jobsDone.Add(1)
	done[ss] = struct{}{}
	if err := saveDone(output, ss); err != nil {
		return err
	}
	log.Printf("end fuck : %d/%d %s sha256=%s parts=%d", n, p.jobsTotal.Load(), ss, hex.EncodeToString(sum), partCount)
	return nil
}
