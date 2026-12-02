package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-contrib/pprof"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/soheilhy/cmux"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	"github.com/mgtv-tech/redis-GunYu/config"
	pb "github.com/mgtv-tech/redis-GunYu/pkg/api/golang"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/mgtv-tech/redis-GunYu/syncer"
)

func (sc *SyncerCmd) startServer() {
	listen := config.GetSyncerConfig().Server.Listen

	if listen == "" {
		return
	}

	// listen
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		sc.waitCloser.Close(err)
		return
	}

	m := cmux.New(listener)
	sc.multiListener = m

	// listener for HTTP1
	httpL := m.Match(cmux.HTTP1())
	// listener for HTTP2
	grpcL := m.Match(cmux.HTTP2())

	// grpc server
	ServerOptions := []grpc.ServerOption{}
	svr := grpc.NewServer(ServerOptions...)
	pb.RegisterApiServiceServer(svr, sc)
	reflection.Register(svr)

	sc.grpcSvr = svr
	usync.SafeGo(func() {
		err = svr.Serve(grpcL)
		if err != nil {
			sc.waitCloser.Close(err)
		}
	}, func(i interface{}) {
		sc.waitCloser.Close(syncer.ErrRestart)
	})

	// http server
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	sc.httpHandler(engine)

	httpSvr := &http.Server{
		Addr:    listen,
		Handler: engine,
	}
	sc.httpSvr = httpSvr

	usync.SafeGo(func() {
		err := httpSvr.Serve(httpL)
		if err != http.ErrServerClosed {
			sc.waitCloser.Close(err)
		}
	}, nil)

	usync.SafeGo(func() {
		m.Serve()
	}, nil)

	sc.logger.Infof("start grpc and http server, listening on %s", listen)
}

func (sc *SyncerCmd) stopServer() {
	if sc.multiListener != nil {
		sc.multiListener.Close()
		sc.multiListener = nil
	}

	if sc.grpcSvr != nil {
		sc.logger.Infof("stop grpc server")

		ctx, cancel := context.WithTimeout(sc.waitCloser.Context(), config.GetSyncerConfig().Server.GracefullStopTimeout)
		defer cancel()

		util.StopWithCtx(ctx, sc.grpcSvr.GracefulStop)
		sc.grpcSvr.Stop()
		sc.grpcSvr = nil
	}

	if sc.httpSvr != nil {
		sc.logger.Infof("stop http server")

		ctx, cancel := context.WithTimeout(sc.waitCloser.Context(), config.GetSyncerConfig().Server.GracefullStopTimeout)
		defer cancel()
		err := sc.httpSvr.Shutdown(ctx)
		if err != nil {
			sc.logger.Errorf("stop http server error : %v", err)
		}
		sc.httpSvr = nil
	}
}

func (sc *SyncerCmd) Sync(req *pb.SyncRequest, stream pb.ApiService_SyncServer) error {
	addr := req.GetNode().GetAddress()
	sy := sc.getSyncer(addr)
	if sy.sync == nil || sy.wait.IsClosed() {
		return status.Error(codes.Unavailable, fmt.Sprintf("syncer(%s) is not running", addr))
	}

	err := sy.sync.ServiceReplica(req, stream)
	if err != nil {
		sc.logger.Errorf("Sync error : addr(%s), err(%v)", addr, err)
		if errors.Is(err, syncer.ErrBreak) { // restart or quit
			sc.getRunWait().Close(err) // stop all syncers
		} else if errors.Is(err, syncer.ErrRole) {
			sy.wait.Close(err) // stop current syncer
		}
	}
	return err
}

func (sc *SyncerCmd) httpHandler(engine *gin.Engine) {
	httpCfg := config.GetSyncerConfig().Server

	// metrics
	engine.GET(httpCfg.MetricRoutePath, func(ctx *gin.Context) {
		h := promhttp.Handler()
		h.ServeHTTP(ctx.Writer, ctx.Request)
	})

	// debug
	pprof.Register(engine, "/debug/pprof")
	engine.GET("/debug/health", func(ctx *gin.Context) {
		ctx.AbortWithStatus(http.StatusOK)
	})

	// process
	engine.DELETE("/", func(ctx *gin.Context) {
		sc.Stop()
	})

	// storage
	engine.POST("/storage/gc", func(ctx *gin.Context) {
		sc.gcStaleCheckpoint(sc.getRunWait().Context())
	})

	syncerGroup := engine.Group("/syncer/")
	type syncerStatus struct {
		Input       string
		Role        string
		Transaction bool
		State       string
	}
	syncerGroup.GET("status", func(ctx *gin.Context) {
		sys := []syncerStatus{}
		sc.mutex.Lock()
		for key, val := range sc.syncers {
			st := syncerStatus{
				Input:       key,
				Role:        val.sync.Role().String(),
				Transaction: val.sync.TransactionMode(),
				State:       val.sync.State().String(),
			}
			if val.sync.IsLeader() {
				st.Role = "leader"
			}
			sys = append(sys, st)
		}
		sc.mutex.Unlock()
		ctx.JSON(http.StatusOK, sys)
	})

	syncerGroup.GET("config", func(ctx *gin.Context) {
		cfg := config.GetSyncerConfig()
		format := ctx.Query("format")
		if format == "json" {
			ctx.JSON(http.StatusOK, cfg)
		} else {
			ctx.YAML(http.StatusOK, cfg)
		}
	})

	syncerGroup.POST("restart", func(ctx *gin.Context) {
		sc.getRunWait().Close(errors.Join(context.Canceled, syncer.ErrRestart))
	})

	syncerGroup.POST("stop", func(ctx *gin.Context) {
		sc.getRunWait().Close(syncer.ErrStopSync)
	})

	serializeInputControl := func(ctx *gin.Context) {
		sc.inputControl.Lock()
		defer sc.inputControl.Unlock()
		ctx.Next()
	}
	syncerGroup.POST("pause", serializeInputControl, func(ctx *gin.Context) {
		inputs := sc.parseInputsFromQuery(ctx)
		if len(inputs) == 0 {
			ctx.AbortWithStatus(http.StatusBadRequest)
			return
		}
		for _, input := range inputs {
			delete(sc.resumeAfterCleanup, input)
			sy := sc.setInputPaused(input, true)
			if sy != nil {
				sy.Pause()
			}
		}
	})

	syncerGroup.POST("resume", serializeInputControl, func(ctx *gin.Context) {
		inputs := sc.parseInputsFromQuery(ctx)
		if len(inputs) == 0 {
			ctx.AbortWithStatus(http.StatusBadRequest)
			return
		}
		for _, input := range inputs {
			delete(sc.resumeAfterCleanup, input)
			sy := sc.setInputPaused(input, false)
			if sy != nil {
				sy.Resume()
			}
		}
	})

	syncerGroup.POST("handover", func(ctx *gin.Context) {
		inputs := sc.parseInputsFromQuery(ctx)
		if len(inputs) == 0 {
			ctx.AbortWithStatus(http.StatusBadRequest)
			return
		}
		for _, input := range inputs {
			sync := sc.getSyncer(input)
			if sync.ownsInput() {
				sync.wait.Close(syncer.ErrLeaderHandover)
			}
		}
	})

	syncerGroup.POST("fullsync", serializeInputControl, sc.fullSyncHandler)
}

func (sc *SyncerCmd) parseInputsFromQuery(ctx *gin.Context) []string {
	qInputs := ctx.Query("inputs")
	if len(qInputs) == 0 {
		return []string{}
	}

	var inputs []string
	if qInputs == "all" {
		inputs = sc.allInputs(sc.getRunWait().Context())
	} else {
		qips := strings.Split(qInputs, ",")
		for _, ip := range qips {
			if ip != "" {
				inputs = append(inputs, ip)
			}
		}
	}

	realInputs := []string{}
	seen := make(map[string]bool, len(inputs))
	inputRedis := config.GetSyncerConfig().Input.Redis
	for _, input := range inputs {
		sy := sc.getSyncer(input)
		if sy.sync == nil {
			shard := inputRedis.GetClusterShard(input)
			if shard == nil {
				return nil
			}
			var real string
			sc.mutex.RLock()
			for _, addr := range shard.AllAddresses() {
				sy := sc.syncers[addr]
				if sy.sync != nil {
					real = addr
					break
				}
			}
			sc.mutex.RUnlock()
			if len(real) == 0 {
				return nil
			}
			input = real
		}
		if !seen[input] {
			seen[input] = true
			realInputs = append(realInputs, input)
		}
	}

	return realInputs
}

func (sc *SyncerCmd) fullSyncHandler(ginCtx *gin.Context) {
	inputs := sc.parseInputsFromQuery(ginCtx)
	if len(inputs) == 0 {
		sc.logger.Errorf("no input")
		ginCtx.AbortWithError(http.StatusBadRequest, errors.New("no input"))
		return
	}
	ctx := ginCtx.Request.Context()
	flushdb := ginCtx.Query("flushdb") == "yes"
	flushCmd := ginCtx.Query("flushCommand") // devops may rename flushdb command
	if flushCmd == "" {
		flushCmd = "flushdb"
	}

	if config.GetSyncerConfig().Cluster != nil {
		err := sc.takeover(ctx, inputs)
		if err != nil {
			sc.logger.Errorf("takeover error : %v", err)
			ginCtx.AbortWithError(http.StatusInternalServerError, err)
			return
		}
	}

	// Preserve operator pauses. A retry also remembers which running inputs
	// the previous attempt held after a partial or uncertain deletion.
	if sc.resumeAfterCleanup == nil {
		sc.resumeAfterCleanup = make(map[string]bool)
	}
	var newlyPaused []string
	var histories [][]string
	for _, input := range inputs {
		sc.mutex.RLock()
		paused, exists := sc.pausedInputs[input]
		sc.mutex.RUnlock()
		if !exists {
			paused = config.GetSyncerConfig().Server.InitialPaused
		}
		if !paused {
			newlyPaused = append(newlyPaused, input)
			sc.resumeAfterCleanup[input] = true
		}
		sy := sc.setInputPaused(input, true)
		if sy == nil {
			ginCtx.AbortWithError(http.StatusInternalServerError, fmt.Errorf("input %s is unavailable", input))
			return
		}
		sy.Pause()
		ids, err := sy.ResetLocalHistory()
		if err != nil {
			ginCtx.AbortWithError(http.StatusInternalServerError, fmt.Errorf("reset local history for %s: %w", input, err))
			return
		}
		histories = append(histories, ids)
	}

	// flushdb
	if flushdb {
		err := sc.flushdb(ctx, inputs, flushCmd)
		if err != nil {
			sc.logger.Errorf("flushdb error : %v", err)
			ginCtx.AbortWithError(http.StatusInternalServerError, err)
			return
		}
	}

	changed, err := sc.clearInputCheckpoints(histories)
	if err != nil {
		if !changed && !flushdb {
			sc.resumeAfterFullsync(newlyPaused)
		}
		sc.logger.Errorf("delCheckpoint error : %v", err)
		ginCtx.AbortWithError(http.StatusInternalServerError, err)
		return
	}
	sc.resumeAfterFullsync(inputs)
}

func (sc *SyncerCmd) takeover(ctx context.Context, inputs []string) error {
	pendingInputs := func() []string {
		sc.mutex.RLock()
		defer sc.mutex.RUnlock()
		var pending []string
		for _, input := range inputs {
			if !sc.syncers[input].ownsInput() {
				pending = append(pending, input)
			}
		}
		return pending
	}
	requestHandover := func() error {
		pending := pendingInputs()
		if len(pending) == 0 {
			return nil
		}
		peers, err := sc.allSyncers(ctx)
		if err != nil {
			return err
		}
		group := usync.NewConGroup(20).NewGroup(ctx, usync.WithCancelIfError(false))
		query := url.Values{"inputs": {strings.Join(pending, ",")}}.Encode()
		sent := false
		for _, peer := range peers {
			if peer == config.GetSyncerConfig().Server.ListenPeer {
				continue
			}
			sent = true
			peer := peer
			group.Go(func(ctx context.Context) error {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+peer+"/syncer/handover?"+query, nil)
				if err != nil {
					return err
				}
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return err
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					return fmt.Errorf("handover from %s: %s", peer, resp.Status)
				}
				sc.logger.Infof("requested handover from %s for inputs %v", peer, pending)
				return nil
			})
		}
		err = group.Wait()
		if !sent && len(pendingInputs()) != 0 {
			return errors.New("no peer available for handover")
		}
		return err
	}

	// Preserve the initial and subsequent retry budgets. Re-read ownership
	// before each retry: a peer may reject a request after it already resigned.
	attempts := 10
	for {
		err := util.RetryLinearJitter(ctx, requestHandover, attempts, time.Second, 0.3)
		for poll := 0; poll < 6; poll++ {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			pending := pendingInputs()
			if len(pending) == 0 {
				return nil
			}
			if err != nil {
				return fmt.Errorf("takeover inputs %v: %w", pending, err)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
		attempts = 3
	}
}

func (sc *SyncerCmd) filterOutput(ctx context.Context, inputs []string) ([]config.RedisConfig, error) {
	outputCfgs := []config.RedisConfig{}
	allInputs := sc.allInputs(ctx)
	if len(allInputs) == len(inputs) {
		outputCfgs = sc.allOutputs(ctx)
	} else { // partial : select related outputs
		outputRedis := config.GetSyncerConfig().Output.Redis
		inputRedis := config.GetSyncerConfig().Input.Redis
		if (inputRedis.IsStandaloneData() && outputRedis.IsCluster()) ||
			inputRedis.IsCluster() && outputRedis.IsStandaloneData() { // can't select related outputs
			return nil, errors.New("redis type of input and output are different")
		} else if inputRedis.IsStandaloneData() && outputRedis.IsStandaloneData() {
			inputNodes := inputRedis.SelNodes(false, config.GetSyncerConfig().Input.SyncFrom)
			outputNodes := outputRedis.SelNodes(false, config.SelNodeStrategyMaster)
			for _, input := range inputs {
				for i := 0; i < len(inputNodes) && i < len(outputNodes); i++ {
					if inputNodes[i].Address() == input {
						outputCfgs = append(outputCfgs, outputNodes[i])
					}
				}
			}
		} else if inputRedis.IsCluster() && outputRedis.IsCluster() {
			if len(inputRedis.GetClusterShards()) != len(outputRedis.GetClusterShards()) ||
				!inputRedis.GetAllSlots().Equal(outputRedis.GetAllSlots()) {
				return nil, errors.New("slots of input and output are inconsistent")
			}

			outputNodes := outputRedis.SelNodes(config.GetSyncerConfig().Input.Mode != config.InputModeStatic, config.SelNodeStrategyMaster)
			for _, input := range inputs {
				inputNode := inputRedis.SelNodeByAddress(input)
				if inputNode == nil {
					return nil, fmt.Errorf("no this redis : %s", input)
				}
				inSlots := inputNode.GetAllSlots()
				for _, out := range outputNodes {
					if inSlots.Equal(out.GetAllSlots()) {
						outputCfgs = append(outputCfgs, out)
					}
				}
			}
		}
	}
	if len(inputs) != len(outputCfgs) {
		return nil, fmt.Errorf("the number of input and output are not equal : input(%d), output(%d)", len(inputs), len(outputCfgs))
	}
	return outputCfgs, nil
}

func (sc *SyncerCmd) flushdb(ctx context.Context, inputs []string, flushCmd string) error {
	// check outputs
	outputCfgs, err := sc.filterOutput(ctx, inputs)
	if err != nil {
		return err
	}

	flushdbOnce := func() error {
		cg := usync.NewConGroup(10)
		group := cg.NewGroup(ctx, usync.WithCancelIfError(false))
		for _, output := range outputCfgs {
			rcfg := output
			rcfg.Type = config.RedisTypeStandalone
			group.Go(func(ctx context.Context) error {
				cli, err := redis.NewStandaloneRedis(rcfg)
				if err != nil {
					return err
				}
				err = common.StringIsOk(cli.Client().Do(flushCmd))
				if err == nil {
					sc.logger.Infof("send %s to %s", flushCmd, rcfg.Address())
				} else {
					sc.logger.Errorf("send %s to %s : %v", flushCmd, rcfg.Address(), err)
				}

				return err
			})
		}
		return group.Wait()
	}

	return util.RetryLinearJitter(ctx, func() error {
		return flushdbOnce()
	}, 10, time.Second, 0.3)
}

func (sc *SyncerCmd) delCheckpoints(_ context.Context, inputs []string) error {
	var histories [][]string
	for _, in := range inputs {
		sy := sc.getSyncer(in)
		if sy.wait != nil {
			if ids := sy.sync.RunIds(); len(ids) > 0 {
				histories = append(histories, ids)
			}
		}
	}
	_, err := sc.clearInputCheckpoints(histories)
	return err
}

func (sc *SyncerCmd) clearInputCheckpoints(histories [][]string) (bool, error) {
	cfg := config.GetSyncerConfig()
	output := cfg.Output.Redis
	var targets []config.RedisConfig
	if output.Type == config.RedisTypeCluster {
		targets = []config.RedisConfig{*output}
	} else if output.IsStandaloneData() {
		targets = output.SelNodes(cfg.Input.Mode != config.InputModeStatic, config.SelNodeStrategyMaster)
	}

	changed := false
	for _, target := range targets {
		cli, err := client.NewRedis(target)
		if err != nil {
			return changed, err
		}
		mutated, err := clearTargetCheckpoints(cli, histories)
		cli.Close()
		changed = changed || mutated
		if err != nil {
			return changed, err
		}
	}
	return changed, nil
}

func clearTargetCheckpoints(cli client.Redis, histories [][]string) (bool, error) {
	pairs, err := checkpoint.GetAllCheckpointHash(cli)
	if err != nil {
		return false, fmt.Errorf("get checkpoint from hash error: redis(%v): %w", cli.Addresses(), err)
	}
	if len(pairs)%2 != 0 {
		return false, fmt.Errorf("the number of values of checkpoint hash is not even: %v", pairs)
	}
	names := make(map[string]string, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		names[pairs[i]] = pairs[i+1]
	}
	changed := false
	for _, ids := range histories {
		// GetCheckpointHash resolves the first mapped run ID. Clear its
		// namespace last, and delete both aliases together when it is shared.
		var namespaces []string
		seen := make(map[string]bool)
		for _, id := range ids {
			name := names[id]
			if name != "" && !seen[name] {
				namespaces = append(namespaces, name)
				seen[name] = true
			}
		}
		for i := len(namespaces) - 1; i >= 0; i-- {
			name := namespaces[i]
			mutated, err := checkpoint.DelCheckpointHistory(cli, name, ids)
			changed = changed || mutated
			if err != nil {
				return changed, fmt.Errorf("DelCheckpoint: cp(%s), runIds(%v): %w", name, ids, err)
			}
		}
	}
	return changed, nil
}

func (sc *SyncerCmd) resumeAfterFullsync(inputs []string) {
	for _, input := range inputs {
		if sc.resumeAfterCleanup[input] {
			delete(sc.resumeAfterCleanup, input)
			if sy := sc.setInputPaused(input, false); sy != nil {
				sy.Resume()
			}
		}
	}
}

func (sc *SyncerCmd) allInputs(ctx context.Context) []string {
	all := config.GetSyncerConfig().Input.Mode != config.InputModeStatic
	inputRedis := config.GetSyncerConfig().Input.Redis.SelNodes(all, config.GetSyncerConfig().Input.SyncFrom)
	addrs := []string{}
	for _, r := range inputRedis {
		addrs = append(addrs, r.Addresses...)
	}
	return addrs
}

func (sc *SyncerCmd) allOutputs(ctx context.Context) []config.RedisConfig {
	rr := config.GetSyncerConfig().Output.Redis.SelNodes(config.GetSyncerConfig().Input.Mode != config.InputModeStatic, config.SelNodeStrategyMaster)
	return rr
}

func (sc *SyncerCmd) allSyncers(ctx context.Context) ([]string, error) {
	sc.mutex.RLock()
	cli := sc.clusterCli
	sc.mutex.RUnlock()
	if cli == nil {
		return nil, errors.New("cluster discovery is not ready")
	}
	return cli.Discover(ctx, sc.registerKey)
}
