package couchbase

import (
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
	"github.com/stretchr/testify/assert"
)

func TestEventConstructors(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)

	m := NewMutateEvent(nil, []byte("k1"), []byte(`{"a":1}`), "col", now, 10, 1)
	assert.True(t, m.IsMutated)
	assert.False(t, m.IsDeleted)
	assert.Equal(t, uint16(1), m.VbID)

	d := NewDeleteEvent(nil, []byte("k2"), nil, "col", now, 11, 2)
	assert.True(t, d.IsDeleted)
	assert.Equal(t, uint64(11), d.Cas)

	e := NewExpireEvent(nil, []byte("k3"), nil, "col", now, 12, 3)
	assert.True(t, e.IsExpired)
	assert.Equal(t, uint16(3), e.VbID)

	p := EventParams{
		ScopeName:      "shop",
		CollectionName: "orders",
		EventTime:      now,
		Key:            []byte("ord-1"),
		Value:          []byte(`{"total":99}`),
		Cas:            50,
		SeqNo:          200,
		RevNo:          4,
		VbUuid:         gocbcore.VbUUID(999),
		VbID:           7,
	}

	mp := NewMutateEventWithParams(p)
	assert.True(t, mp.IsMutated)
	assert.Equal(t, "shop", mp.ScopeName)
	assert.Equal(t, uint64(200), mp.SeqNo)
	assert.Equal(t, gocbcore.VbUUID(999), mp.VbUuid)

	dp := NewDeleteEventWithParams(p)
	assert.True(t, dp.IsDeleted)
	assert.Equal(t, "orders", dp.CollectionName)

	ep := NewExpireEventWithParams(p)
	assert.True(t, ep.IsExpired)
	assert.Equal(t, uint64(4), ep.RevNo)
}
