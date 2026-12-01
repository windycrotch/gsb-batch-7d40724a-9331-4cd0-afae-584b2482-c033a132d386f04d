package pipeline

import (
	"context"
	"sync"

	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
)

type PipelineManager struct {
	pipelines []*CDCPipeline
	cdcConfs  []config.CDCConfig

	wg  *sync.WaitGroup
	ctx context.Context
}

func NewPipelineManager(confPath string) (*PipelineManager, error) {
	// iterate over confPath, find any toml file and create a pipeline for each one
	log.Infof("loading cfg files from '%s'", confPath)
	cdcConfs, err := config.NewCDCConfigList(confPath)
	if err != nil {
		return nil, err
	}

	ctx := context.Background()
	wg := sync.WaitGroup{}

	pm := PipelineManager{
		make([]*CDCPipeline, 0),
		cdcConfs,
		&wg,
		ctx,
	}

	return &pm, nil
}

// Start launches every configured pipeline. Each pipeline runs in its own
// goroutine with its own WaitGroup bookkeeping, so one pipeline failing or
// closing never affects the delivery or state progression of the others.
func (pm *PipelineManager) Start() {
	for _, conf := range pm.cdcConfs {
		if err := pm.startNewPipeline(conf); err != nil {
			// A configuration/startup error for one pipeline must not take
			// down the already-running pipelines.
			log.Errorf("failed to start pipeline %q: %v", conf.Mysql.Name, err)
		}
	}

	log.Infof("pipeline(s) creation finished successfully")

	pm.wg.Wait()
}

// Shutdown closes every pipeline. A failure closing one pipeline is reported
// but does not prevent the remaining pipelines from being closed.
func (pm *PipelineManager) Shutdown() {
	for _, p := range pm.pipelines {
		if err := p.Close(); err != nil {
			log.Errorf("error while closing pipeline: %v", err)
		}
	}
}

func (pm *PipelineManager) startNewPipeline(conf config.CDCConfig) error {
	newPipeline, err := NewCDCPipeline(conf.Mysql.Name, &conf)
	if err != nil {
		return err
	}

	log.Infof(
		"creating new pipeline for source=%s, sink=%s",
		conf.Mysql.Name,
		conf.KafkaSink.Name)

	if err := newPipeline.Init(); err != nil {
		_ = newPipeline.Close()
		return err
	}

	pm.pipelines = append(pm.pipelines, newPipeline)

	pm.wg.Add(1)
	go func(p *CDCPipeline) {
		defer pm.wg.Done()
		// Contain any unexpected panic inside this pipeline so it can never
		// crash the process or the sibling pipelines.
		defer func() {
			if r := recover(); r != nil {
				log.Errorf("pipeline %q panicked and was stopped: %v", p.name, r)
				_ = p.Close()
			}
		}()

		if err := p.Run(pm.ctx); err != nil {
			log.Errorf("pipeline %q stopped with error: %v", p.name, err)
		}
	}(newPipeline)

	return nil
}
