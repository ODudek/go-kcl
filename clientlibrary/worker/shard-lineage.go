package worker

import (
	"context"
	"errors"
	"sync"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

// answer is the outcome of a question about a shard's ancestors, which can't
// always be answered: the lease table may be unreadable for one of them.
type answer int

const (
	unknown answer = iota
	no
	yes
)

// lineage decides, from the parents of the listed shards, which shards may be
// leased and where a shard without a checkpoint starts. After a split or a
// merge the records of a partition key continue in the child shards, so a
// child is leased only once its parents have been read to the end, and then
// read from its beginning.
//
// It holds what one refresh of the shards read from the checkpointer; the lease
// owners and checkpoints are read live from shards. It is only used on the
// eventLoop goroutine.
type lineage struct {
	shards       map[string]*par.ShardStatus
	checkpointer chk.Checkpointer
	kclConfig    *config.KinesisClientLibConfiguration

	// consumed holds the shards this worker was consuming at the refresh. Their
	// checkpoint in memory may not be stored: the record processor's
	// checkpointer sets it before writing it.
	consumed map[string]bool
	// unreadable holds the shards whose lease couldn't be read at the refresh.
	unreadable map[string]bool
	// descends remembers the answers of descendsFromConsumed. Streams that
	// split and merge repeatedly have many paths to the same ancestor.
	descends map[string]answer
	// delisted remembers whether a parent that has left the stream has a row
	// in the lease table, so it is read at most once per refresh.
	delisted map[string]answer
	// started remembers the answers of descendantHasRow, and children, built
	// when it is first needed, the shards each shard was split or merged into.
	started  map[string]answer
	children map[string][]*par.ShardStatus
}

func (w *Worker) newLineage() *lineage {
	return &lineage{
		shards:       w.shardStatus,
		checkpointer: w.checkpointer,
		kclConfig:    w.kclConfig,
		consumed:     map[string]bool{},
		unreadable:   map[string]bool{},
		descends:     map[string]answer{},
		delisted:     map[string]answer{},
		started:      map[string]answer{},
	}
}

// currentLineage returns the lineage of the last refresh, or an empty one
// before the first.
func (w *Worker) currentLineage() *lineage {
	if w.lineage == nil {
		return w.newLineage()
	}
	return w.lineage
}

// parentIDs returns the parents of a shard: none, one after a split, two after
// a merge.
func parentIDs(shard *par.ShardStatus) []string {
	var ids []string
	for _, id := range []string{shard.ParentShardId, shard.AdjacentParentShardId} {
		if id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

// hasRow reports whether the shard has a row in the lease table, that is,
// whether some worker of this application has ever leased it. FetchCheckpoint
// fills in the owner and the timeout of a row without a checkpoint too, and a
// released lease keeps its timeout.
func hasRow(shard *par.ShardStatus) bool {
	return shard.GetLeaseOwner() != "" || !shard.GetLeaseTimeout().IsZero() || shard.GetCheckpoint() != ""
}

// fetchRow reads the row of a shard that is not in the shard cache, or that
// must be read without touching the cache. A missing row is not an error.
func fetchRow(ctx context.Context, checkpointer chk.Checkpointer, shardID string) (*par.ShardStatus, error) {
	shard := &par.ShardStatus{ID: shardID, Mux: &sync.RWMutex{}}
	if err := checkpointer.FetchCheckpoint(ctx, shard); err != nil && !errors.Is(err, chk.ErrSequenceIDNotFound) {
		return nil, err
	}
	return shard, nil
}

// descendsFromConsumed reports whether this application has consumed an
// ancestor of the shard. Every record of the shard is then newer than what was
// read from that ancestor, so none may be skipped. The answer is unknown when
// an ancestor's row couldn't be read and no other ancestor settles it.
func (l *lineage) descendsFromConsumed(ctx context.Context, shard *par.ShardStatus) answer {
	if known, ok := l.descends[shard.ID]; ok {
		return known
	}
	// Shards don't form cycles, but the recursion must end if one is listed.
	l.descends[shard.ID] = no

	result := no
	for _, id := range parentIDs(shard) {
		parentConsumed := l.wasConsumed(ctx, id)
		if parentConsumed == yes {
			result = yes
			break
		}
		if parentConsumed == unknown {
			result = unknown
		}
	}
	l.descends[shard.ID] = result
	return result
}

// wasConsumed reports whether this application has consumed the shard or one of
// its ancestors.
func (l *lineage) wasConsumed(ctx context.Context, id string) answer {
	shard, listed := l.shards[id]
	if !listed {
		return l.delistedHasRow(ctx, id)
	}
	if hasRow(shard) {
		return yes
	}
	if result := l.descendsFromConsumed(ctx, shard); result != no {
		return result
	}
	if l.unreadable[id] {
		return unknown
	}
	return no
}

// delistedHasRow reports whether a shard that has left the stream has a row.
func (l *lineage) delistedHasRow(ctx context.Context, id string) answer {
	if known, ok := l.delisted[id]; ok {
		return known
	}
	result := no
	row, err := fetchRow(ctx, l.checkpointer, id)
	if err != nil {
		if ctx.Err() == nil {
			l.kclConfig.Logger.Warnf("Couldn't fetch the lease of parent shard %s: %+v", id, err)
		}
		result = unknown
	} else if hasRow(row) {
		result = yes
	}
	l.delisted[id] = result
	return result
}

// startDependsOnLineage reports whether the shard's ancestors decide where it is
// read from: there is no checkpoint to resume from, and the configured LATEST
// would skip records if the application has been reading the ancestors.
func (l *lineage) startDependsOnLineage(shard *par.ShardStatus) bool {
	return l.kclConfig.InitialPositionInStream == config.LATEST && shard.GetCheckpoint() == ""
}

// startsAtTrimHorizon reports whether a shard configured to start at LATEST is
// read from its beginning instead. Any worker gets the same answer until the
// shard's first checkpoint, so it also holds when the shard changes hands
// before that.
func (l *lineage) startsAtTrimHorizon(ctx context.Context, shard *par.ShardStatus) bool {
	return l.startDependsOnLineage(shard) && l.descendsFromConsumed(ctx, shard) == yes
}

// descendantHasRow reports whether this application has leased a descendant of
// the shard.
func (l *lineage) descendantHasRow(id string) answer {
	if known, ok := l.started[id]; ok {
		return known
	}
	if l.children == nil {
		l.children = map[string][]*par.ShardStatus{}
		for _, shard := range l.shards {
			for _, parentID := range parentIDs(shard) {
				l.children[parentID] = append(l.children[parentID], shard)
			}
		}
	}
	// See descendsFromConsumed.
	l.started[id] = no

	result := no
	for _, child := range l.children[id] {
		childStarted := yes
		if !hasRow(child) {
			childStarted = l.descendantHasRow(child.ID)
			if childStarted == no && l.unreadable[child.ID] {
				childStarted = unknown
			}
		}
		if childStarted == yes {
			result = yes
			break
		}
		if childStarted == unknown {
			result = unknown
		}
	}
	l.started[id] = result
	return result
}

// isHistory reports whether the shard was closed before the application
// started reading there. Such a shard is never leased and nothing waits for it.
//
// The application hasn't leased it, nor any of its ancestors, and this worker
// hasn't seen it open. With LATEST that is enough: otherwise a new application
// on a stream that was resharded earlier would lease the closed parents, and
// then read their children from the beginning. With any other position it is
// history if a descendant was leased. Parents are leased first, so the
// application must have started at that descendant, with LATEST, and changing
// the position later must not make it go back.
func (l *lineage) isHistory(ctx context.Context, shard *par.ShardStatus) answer {
	if hasRow(shard) || shard.EndingSequenceNumber == "" { // as listed when this worker found it
		return no
	}
	result := yes
	if l.kclConfig.InitialPositionInStream != config.LATEST {
		if result = l.descendantHasRow(shard.ID); result == no {
			return no
		}
	}
	switch l.descendsFromConsumed(ctx, shard) {
	case yes:
		return no
	case unknown:
		return unknown
	default:
		return result
	}
}

// consumable reports whether the application should read the shard at all. A
// shard that may be history counts as consumable, so its children wait for it.
func (l *lineage) consumable(ctx context.Context, shard *par.ShardStatus) bool {
	return l.isHistory(ctx, shard) != yes
}

// blocked reports whether the shard must wait for a parent: reading it now would
// deliver its records before older ones with the same partition key. A parent
// that has left the stream can't be read any more, so nothing waits for it,
// whatever its last checkpoint. A parent whose lease can't be read may be
// unfinished, so it is waited for, and so is a row that must be read to know
// where this shard starts or whether it is to be read at all.
func (l *lineage) blocked(ctx context.Context, shard *par.ShardStatus) bool {
	for _, id := range parentIDs(shard) {
		parent, listed := l.shards[id]
		if !listed || l.finished(parent) {
			continue
		}
		if l.unreadable[id] || l.consumable(ctx, parent) {
			return true
		}
	}
	return l.isHistory(ctx, shard) == unknown || l.startDependsOnLineage(shard) && l.descendsFromConsumed(ctx, shard) == unknown
}

// finished reports whether the shard has been processed to its end, as stored
// in the lease table. While this worker still consumes the shard, or couldn't
// read its lease, a SHARD_END in memory may be one that was never stored.
func (l *lineage) finished(shard *par.ShardStatus) bool {
	return !l.consumed[shard.ID] && !l.unreadable[shard.ID] && shard.GetCheckpoint() == chk.ShardEnd
}

// leasable reports whether a free shard may be leased now.
func (l *lineage) leasable(ctx context.Context, shard *par.ShardStatus) bool {
	return l.consumable(ctx, shard) && !l.blocked(ctx, shard)
}
