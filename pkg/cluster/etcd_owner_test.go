package cluster

import (
	"context"
	"errors"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

type leaseSnapshot struct {
	clientv3.KV
	rows   []*mvccpb.KeyValue
	err    error
	prefix string
}

func (s *leaseSnapshot) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	s.prefix = key
	return &clientv3.GetResponse{Kvs: s.rows, Count: int64(len(s.rows))}, s.err
}
func TestEtcdLeaseMustMatchOwnerRevision(t *testing.T) {
	ctx := context.Background()
	s := &leaseSnapshot{}
	c := &clientv3.Client{KV: s}
	cluster := &etcdCluster{cli: c}
	e := cluster.NewElection(ctx, "group/input/", "peer-a").(*etcdElection)
	e.key, e.rev = "group/input/lease", 3
	require.ErrorIs(t, e.Renew(ctx), ErrNoLeader)
	_, err := e.Leader(ctx)
	require.ErrorIs(t, err, ErrNoLeader)
	s.rows = []*mvccpb.KeyValue{{Key: []byte(e.key), CreateRevision: 3, Value: []byte("peer-a")}}
	require.NoError(t, e.Renew(ctx))
	s.rows[0] = &mvccpb.KeyValue{Key: []byte(e.key), CreateRevision: 4, Value: []byte("peer-b")}
	require.ErrorIs(t, e.Renew(ctx), ErrNotLeader)
	leader, err := e.Leader(ctx)
	require.NoError(t, err)
	require.Equal(t, "group/input/", s.prefix)
	require.Equal(t, RoleInfo{Role: RoleLeader, Address: "peer-b"}, *leader)
	s.rows = append(s.rows, &mvccpb.KeyValue{Value: []byte("peer-c")})
	peers, err := cluster.Discover(ctx, "group/registry/")
	require.NoError(t, err)
	require.Equal(t, "group/registry/", s.prefix)
	require.Equal(t, []string{"peer-b", "peer-c"}, peers)
	s.err = errors.New("registry unavailable")
	require.ErrorIs(t, e.Renew(ctx), s.err)
	_, err = e.Leader(ctx)
	require.ErrorIs(t, err, s.err)
	_, err = cluster.Discover(ctx, "group/registry/")
	require.ErrorIs(t, err, s.err)
	_, err = NewEtcdCluster(ctx, config.EtcdConfig{})
	require.Error(t, err)
}

type electionLease struct{ clientv3.Lease }

func (electionLease) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	updates := make(chan *clientv3.LeaseKeepAliveResponse)
	go func() { <-ctx.Done(); close(updates) }()
	return updates, nil
}

type electionTxn struct {
	clientv3.KV
	compares []clientv3.Cmp
	yes, no  []clientv3.Op
	reply    *clientv3.TxnResponse
	err      error
	deleted  string
}

func (f *electionTxn) Txn(context.Context) clientv3.Txn       { return f }
func (f *electionTxn) If(c ...clientv3.Cmp) clientv3.Txn      { f.compares = c; return f }
func (f *electionTxn) Then(ops ...clientv3.Op) clientv3.Txn   { f.yes = ops; return f }
func (f *electionTxn) Else(ops ...clientv3.Op) clientv3.Txn   { f.no = ops; return f }
func (f *electionTxn) Commit() (*clientv3.TxnResponse, error) { return f.reply, f.err }
func (f *electionTxn) Delete(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.DeleteResponse, error) {
	f.deleted = key
	return &clientv3.DeleteResponse{}, nil
}

func TestEtcdCampaignUsesRevisionForResignAndCleansLosingLease(t *testing.T) {
	ctx := context.Background()
	f := &electionTxn{}
	cli := clientv3.NewCtxClient(ctx)
	cli.KV = f
	cli.Lease = electionLease{}
	session, err := concurrency.NewSession(cli, concurrency.WithLease(0xab))
	require.NoError(t, err)
	defer session.Orphan()
	e := (&etcdCluster{cli: cli, sess: session}).NewElection(ctx, "group/input/", "peer-b")
	const key = "group/input/ab"
	rangeReply := func(revision int64) *etcdpb.ResponseOp {
		return &etcdpb.ResponseOp{Response: &etcdpb.ResponseOp_ResponseRange{ResponseRange: &etcdpb.RangeResponse{Kvs: []*mvccpb.KeyValue{{CreateRevision: revision}}}}}
	}
	f.reply = &clientv3.TxnResponse{Header: &etcdpb.ResponseHeader{Revision: 7}, Succeeded: true, Responses: []*etcdpb.ResponseOp{nil, rangeReply(7)}}
	role, err := e.Campaign(ctx)
	require.NoError(t, err)
	require.Equal(t, RoleLeader, role)
	require.Len(t, f.compares, 1)
	require.Equal(t, key, string(f.compares[0].Key))
	require.Len(t, f.yes, 2)
	require.True(t, f.yes[0].IsPut())
	require.Equal(t, key, string(f.yes[0].KeyBytes()))
	require.Equal(t, "peer-b", string(f.yes[0].ValueBytes()))
	require.True(t, f.no[0].IsGet())
	f.reply = &clientv3.TxnResponse{Header: &etcdpb.ResponseHeader{Revision: 10}, Responses: []*etcdpb.ResponseOp{rangeReply(7), rangeReply(7)}}
	role, err = e.Campaign(ctx)
	require.NoError(t, err)
	require.Equal(t, RoleLeader, role)
	require.NoError(t, e.Resign(ctx))
	cmp := etcdpb.Compare(f.compares[0])
	require.EqualValues(t, 7, cmp.GetCreateRevision())
	require.True(t, f.yes[0].IsDelete())
	require.Equal(t, key, string(f.yes[0].KeyBytes()))
	f.reply.Responses[1] = rangeReply(3)
	role, err = e.Campaign(ctx)
	require.NoError(t, err)
	require.Equal(t, RoleFollower, role)
	require.Equal(t, key, f.deleted)
	f.err = errors.New("no quorum")
	role, err = e.Campaign(ctx)
	require.ErrorIs(t, err, f.err)
	require.Equal(t, RoleCandidate, role)
}
