package raftnode

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGroupManager_RegisterAndLookup(t *testing.T) {
	gm := NewGroupManager()

	require.Error(t, gm.Register(nil))
	require.Error(t, gm.Register(&GroupContext{GroupID: ""}))

	g0 := &GroupContext{GroupID: "shard-0"}
	g1 := &GroupContext{GroupID: "shard-1"}
	g2 := &GroupContext{GroupID: "shard-2"}

	require.NoError(t, gm.Register(g2))
	require.NoError(t, gm.Register(g0))

	// Duplicate registration fails
	require.Error(t, gm.Register(&GroupContext{GroupID: "shard-0"}))

	// Empty groupID does not match when multiple groups exist
	_, ok := gm.Get("")
	require.False(t, ok)

	got, ok := gm.Get("shard-0")
	require.True(t, ok)
	require.Equal(t, g0, got)

	require.NoError(t, gm.Register(g1))
	require.Equal(t, []string{"shard-0", "shard-1", "shard-2"}, gm.GroupIDs())

	groups := gm.Groups()
	require.Len(t, groups, 3)
	require.Equal(t, "shard-0", groups[0].GroupID)
	require.Equal(t, "shard-1", groups[1].GroupID)
	require.Equal(t, "shard-2", groups[2].GroupID)
}

func TestGroupManager_SingleGroupFallback(t *testing.T) {
	gm := NewGroupManager()
	g0 := &GroupContext{GroupID: "default"}
	require.NoError(t, gm.Register(g0))

	got, ok := gm.Get("")
	require.True(t, ok)
	require.Equal(t, g0, got)
}
