package repository

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	lua "github.com/yuin/gopher-lua"
)

func TestInflightAggregateLegacyBootstrapDuplicateAndRollback(t *testing.T) {
	_, cache, _ := newInflightTestEnv(t, true, 60)
	ctx := context.Background()
	legacy := &billingCache{rdb: cache.rdb}
	ok, _, err := legacy.ReserveInflightBalance(ctx, 19, "old", 3, 10, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	ok, sum, err := cache.ReserveInflightBalance(ctx, 19, "new", 4, 10, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.InDelta(t, 3, sum, 1e-9)
	// Reusing a reservation replaces its amount and does not charge it twice.
	ok, sum, err = cache.ReserveInflightBalance(ctx, 19, "new", 6, 10, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.InDelta(t, 3, sum, 1e-9)
	ok, _, err = cache.ReserveInflightBalance(ctx, 19, "denied", 2, 10, time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, cache.ReleaseInflightBalance(ctx, 19, "old"))
	require.NoError(t, cache.ReleaseInflightBalance(ctx, 19, "old"))
	// A coordinated rollback can still read both legacy keys. Re-enabling
	// after its writes uses a fresh epoch, never a potentially stale total.
	require.NoError(t, legacy.ReleaseInflightBalance(ctx, 19, "new"))
	ok, _, err = legacy.ReserveInflightBalance(ctx, 19, "rollback", 8, 10, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	cache.SetInflightAggregationEpoch("after-rollback")
	ok, sum, err = cache.ReserveInflightBalance(ctx, 19, "denied", 3, 10, time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	require.InDelta(t, 8, sum, 1e-9)
}

func TestInflightAggregateExpiryAndRenewalPreserveTotals(t *testing.T) {
	_, cache, _ := newInflightTestEnv(t, true, 60)
	ctx := context.Background()
	zkey, hkey := billingInflightKeys(20)
	pipe := cache.rdb.Pipeline()
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("expired-%d", i)
		pipe.ZAdd(ctx, zkey, redis.Z{Score: float64(time.Now().Add(-time.Minute).UnixMilli()), Member: id})
		pipe.HSet(ctx, hkey, id, "1")
	}
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)
	ok, sum, err := cache.ReserveInflightBalance(ctx, 20, "live", 7, 10, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, sum)
	ok, err = cache.RenewInflightBalance(ctx, 20, "live", time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	ok, sum, err = cache.ReserveInflightBalance(ctx, 20, "short", 2, 10, time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	require.InDelta(t, 7, sum, 1e-9)
	ttl, err := cache.rdb.PTTL(ctx, hkey).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, 59*time.Minute, "a short reservation must not expire another live member's keys")
	require.NoError(t, cache.ReleaseInflightBalance(ctx, 20, "short"))
	_, err = cache.rdb.ZAdd(ctx, zkey, redis.Z{Score: float64(time.Now().Add(-time.Second).UnixMilli()), Member: "live"}).Result()
	require.NoError(t, err)
	ok, err = cache.RenewInflightBalance(ctx, 20, "live", time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	ok, sum, err = cache.ReserveInflightBalance(ctx, 20, "fresh", 10, 10, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, sum)
}

func TestInflightAggregateScopeDuplicateAndLostTotal(t *testing.T) {
	_, cache, _ := newInflightTestEnv(t, true, 60)
	ctx := context.Background()
	_, err := cache.ReserveInflightScope(ctx, "apikey:18", "one", 4, time.Minute)
	require.NoError(t, err)
	_, err = cache.ReserveInflightScope(ctx, "apikey:18", "two", 2, time.Minute)
	require.NoError(t, err)
	others, err := cache.ReserveInflightScope(ctx, "apikey:18", "one", 5, time.Minute)
	require.NoError(t, err)
	require.InDelta(t, 2, others, 1e-9)
	_, hkey := billingInflightScopeKeys("apikey:18")
	require.NoError(t, cache.rdb.Del(ctx, hkey+":total:test").Err())
	require.NoError(t, cache.ReleaseInflightScope(ctx, "apikey:18", "two"))
	others, err = cache.ReserveInflightScope(ctx, "apikey:18", "three", 1, time.Minute)
	require.NoError(t, err)
	require.InDelta(t, 5, others, 1e-9)
}

func TestInflightAggregateRealRedisHotPath(t *testing.T) {
	binary, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is required for command-count and latency evidence")
	}
	socket := filepath.Join(t.TempDir(), "redis.sock")
	cmd := exec.Command(binary, "--port", "0", "--unixsocket", socket, "--unixsocketperm", "700", "--save", "", "--appendonly", "no")
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	rdb := redis.NewClient(&redis.Options{Network: "unix", Addr: socket, MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	ctx := context.Background()
	require.Eventually(t, func() bool { return rdb.Ping(ctx).Err() == nil }, 3*time.Second, 10*time.Millisecond)
	cache := &billingCache{rdb: rdb, inflightAggregationEpoch: "perf"}
	zkey, hkey := billingInflightKeys(99)
	pipe := rdb.Pipeline()
	for i := 0; i < 10000; i++ {
		id := strconv.Itoa(i)
		pipe.ZAdd(ctx, zkey, redis.Z{Score: float64(time.Now().Add(time.Hour).UnixMilli()), Member: id})
		pipe.HSet(ctx, hkey, id, "0.25")
	}
	_, err = pipe.Exec(ctx)
	require.NoError(t, err)
	_, sum, err := cache.ReserveInflightBalance(ctx, 99, "warm", 1, 10000, time.Hour)
	require.NoError(t, err)
	require.InDelta(t, 2500, sum, 1e-9)
	require.NoError(t, cache.ReleaseInflightBalance(ctx, 99, "warm"))
	calls := func() map[string]int64 {
		text, err := rdb.Info(ctx, "commandstats").Result()
		require.NoError(t, err)
		out := make(map[string]int64)
		for _, line := range strings.Split(text, "\n") {
			name, rest, ok := strings.Cut(line, ":calls=")
			if !ok {
				continue
			}
			value, _, _ := strings.Cut(rest, ",")
			out[name], err = strconv.ParseInt(value, 10, 64)
			require.NoError(t, err)
		}
		return out
	}
	run := func(c *billingCache) time.Duration {
		start := time.Now()
		for i := 0; i < 100; i++ {
			ok, sum, err := c.ReserveInflightBalance(ctx, 99, "temporary", 1, 10000, time.Hour)
			require.NoError(t, err)
			require.True(t, ok)
			require.InDelta(t, 2500, sum, 1e-9)
			require.NoError(t, c.ReleaseInflightBalance(ctx, 99, "temporary"))
		}
		return time.Since(start)
	}
	before := calls()
	fast := run(cache)
	after := calls()
	require.Equal(t, before["cmdstat_hvals"], after["cmdstat_hvals"])
	require.Equal(t, before["cmdstat_zrange"], after["cmdstat_zrange"], "warm admission must not scan live reservations")
	legacy := run(&billingCache{rdb: rdb})
	t.Logf("isolated Redis: 10000 live reservations; 100 admit/release pairs: legacy=%s aggregate=%s; no timing ratio assertion", legacy, fast)
	// Expiry larger than Lua's unpack limit is safe and fully frees capacity.
	pipe = rdb.Pipeline()
	for i := 0; i < 10000; i++ {
		pipe.ZAdd(ctx, zkey, redis.Z{Score: 0, Member: strconv.Itoa(i)})
	}
	_, err = pipe.Exec(ctx)
	require.NoError(t, err)
	ok, sum, err := cache.ReserveInflightBalance(ctx, 99, "after-expiry", 1, 1, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, sum)
	require.Equal(t, int64(1), rdb.ZCard(ctx, zkey).Val())
}

// Capture the production script through Eval without opening a connection.
type bookkeepingScript struct {
	redis.Scripter
	source string
}

func (s *bookkeepingScript) Eval(_ context.Context, src string, _ []string, _ ...any) *redis.Cmd {
	s.source = src
	return nil
}

// The fixture has one sorted prefix of expired IDs, then live IDs, all worth
// one unit. The cursor models score lookup without scanning live members.
func bookkeepingLua(t testing.TB, script *redis.Script, setup, check string) func() {
	t.Helper()
	s := new(bookkeepingScript)
	script.Eval(t.Context(), s, nil)
	l := lua.NewState()
	t.Cleanup(l.Close)
	err := l.DoString(`
redis = {}
function redis.call(cmd,k,a,b,c,d,e)
  if cmd=="GET" then return total
  elseif cmd=="SET" then total=a
  elseif cmd=="PTTL" then return 100
  elseif cmd=="PEXPIRE" then return 1
  elseif cmd=="ZCARD" then return count
  elseif cmd=="HVALS" then
    scans=scans+1
    local vals={}
    for _,v in pairs(amounts) do vals[#vals+1]=v end
    return vals
  elseif cmd=="ZRANGE" then
    scans=scans+1
    local ids={}
    for i=a+1,math.min(b+1,n) do ids[#ids+1]=i end
    return ids
  elseif cmd=="ZRANGEBYSCORE" then
    local ids={}
    for i=first,math.min(expired,first+(e or n)-1) do ids[#ids+1]=i end
    return ids
  elseif cmd=="HGET" then return amounts[a]
  elseif cmd=="HSET" then amounts[a]=b
  elseif cmd=="HDEL" then amounts[a]=nil
  elseif cmd=="ZSCORE" then return amounts[a] and "200" or false
  elseif cmd=="ZADD" then if not amounts[b] then count=count+1 end
  elseif cmd=="ZREM" then
    assert(a==first)
    first=first+1
    count=count-1
    return 1
  else error(cmd) end
end
function run(KEYS,ARGV)
` + s.source + "\nend\n" + setup + "\nfunction step()\n" + check + "\nend")
	require.NoError(t, err)
	fn := lua.P{Fn: l.GetGlobal("step"), Protect: true}
	return func() {
		if err := l.CallByParam(fn); err != nil {
			t.Fatal(err)
		}
	}
}

func reservationStep(t testing.TB, n int, kind, mode string) func() {
	cache := new(billingCache)
	if mode != "legacy" {
		cache.SetInflightAggregationEpoch(strconv.FormatInt(time.Now().UnixNano(), 10))
	}
	legacy, aggregate := reserveInflightBalanceScript, reserveInflightBalanceAggregateScript
	if kind == "scope" {
		legacy, aggregate = reserveInflightScopeScript, reserveInflightScopeAggregateScript
	}
	script, keys := cache.inflightScript(legacy, aggregate, "z", "h")
	return bookkeepingLua(t, script, fmt.Sprintf(`
n,mode,amounts=%d,"%s",{}
for i=1,n do amounts[i]="1" end
keys={"z","h",%q}
args={"100","200","req","2","20000","20000"}
expired=mode=="expiry" and n or 0
`, n, mode, keys[len(keys)-1]), `
first,count,scans,total=1,n,0,tostring(n)
amounts.req=nil
if mode=="lost" then total=nil end
if mode=="duplicate" then amounts.req="3" count=n+1 total=tostring(n+3) end
if expired>0 then for i=1,n do amounts[i]="1" end end
local result=run(keys,args)
if type(result)=="table" then assert(result[1]==1) result=result[2] end
assert(tonumber(result)==n-expired and count==n-expired+1)
assert((scans>0)==(mode=="legacy" or mode=="lost"))
if mode~="legacy" then assert(tonumber(total)==n-expired+2) end
`)
}

func TestSocketFreeInflight(t *testing.T) {
	for _, kind := range []string{"balance", "scope"} {
		for _, mode := range []string{"legacy", "warm", "duplicate", "expiry", "lost"} {
			reservationStep(t, 300, kind, mode)()
		}
	}
}

func TestSocketFreeReleaseIndex(t *testing.T) {
	releaseIndexStep(t)()
}

func releaseIndexStep(t testing.TB) func() {
	return bookkeepingLua(t, releaseSlotScript, `
local slots
local wait,index=0,0
function redis.call(cmd,k,a,b)
  if cmd=="TIME" then return {"1000","0"} end
  if k=="wait" and cmd=="GET" then return tostring(wait) end
  if k=="index" then
    if cmd=="ZADD" then assert(b=="42") index=a
    else assert(cmd=="ZREM" and a=="42") index=nil end
  elseif k=="regular" then
    if cmd=="ZREM" then slots[a]=nil
    elseif cmd=="ZREMRANGEBYSCORE" then
      assert(b==900)
      for mk,mv in pairs(slots) do if mv<=b then slots[mk]=nil end end
    elseif cmd=="ZCARD" then
      local n=0 for _ in pairs(slots) do n=n+1 end return n
    else error(cmd) end
  else error(k) end
end
redis.pcall=redis.call
function release(id,w)
  wait=w
  run({"regular","wait","index"},{id,"42","100","150"})
  return index
end
`, `
slots={owner=999,other=901,expired=900}
assert(release("owner",0)==1100)
assert(not slots.owner and not slots.expired and slots.other)
assert(release("owner",1)==1150)
assert(release("other",1)==1150)
assert(release("other",0)==nil)
`)
}
