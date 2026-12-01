package service

const (
	defaultPageSize = 20
	maxPageSize     = 100
)

// normalizePage clamps user-supplied page/pageSize into a sane range and
// returns the SQL LIMIT/OFFSET pair plus the clamped values themselves
// (so handlers can echo back what was actually applied).
func normalizePage(page, pageSize int) (limit, offset, normPage, normPageSize int) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = defaultPageSize
	}
	if pageSize > maxPageSize {
		pageSize = maxPageSize
	}
	return pageSize, (page - 1) * pageSize, page, pageSize
}

func totalPages(total, pageSize int) int {
	if pageSize <= 0 {
		return 0
	}
	pages := total / pageSize
	if total%pageSize != 0 {
		pages++
	}
	return pages
}
