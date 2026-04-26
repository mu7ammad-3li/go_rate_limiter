package rate_limiter

import (
	"testing"
	"time"
	"sync"
	"sync/atomic"

)

func TestAllow_SingleRequest(t *testing.T){
	fc :=&FakeClock{}
	fc.SetTime(time.Unix(1000,0))
	l :=NewLimiter(newMemoryStore(),fc)
	limit :=Limit{
		Rate:10,
		Window:time.Minute,
	}
	res,err:=l.Allow ("user:1",limit)
	if err!=nil{
		t.Fatalf("unedxpected error %v ",err)
	}
	if !res.Allowed{
		t.Errorf("expected allowed got deniedd ")

	}
	if res.Remaining !=9{
		t.Errorf("Expected 9 Got %d ",res.Remaining)
	}

}
func TestAllow_OverLimit(t *testing.T){
	fc :=&FakeClock{}
	fc.SetTime(time.Unix(1000,0))
	l :=NewLimiter(newMemoryStore(),fc)
	limit :=Limit{
		Rate:5,
		Window:time.Minute,
	}
	for i := 0 ;i<5 ;i++{
		res ,_ := l.Allow("user:1", limit)
		if !res.Allowed{
			t.Errorf("Expected Allowed , Got Denied req %d",i+1)
		}
		}
	res, _ := l.Allow("user:1", limit)
	if res.Allowed{
		t.Errorf("Expected Denied Dut Got Allowed ")
	}
	if res.RetryAfter <= 0 {
		t.Errorf ("Expected retry >0 Got %v",res.RetryAfter)
	}

}

func TestAllow_SeamCase(t *testing.T){
	fc:=&FakeClock{}
	windowStart :=time.Unix(0,0)
	fc.SetTime(windowStart)
	t.Logf("Time started at %v NS\n",fc.Now().UnixNano())
	l :=NewLimiter(newMemoryStore(),fc)
	limit :=Limit{Rate:10,Window:time.Minute}

	//send 8 req in the first Window
	for i:=0 ;i<8;i++{
		res ,_ := l.Allow("user:1", limit)
		t.Logf("req:%d Allowed?: %v Remaining: %v\n" ,i+1,res.Allowed,res.Remaining )
	}

	//Move the clock to the next Window
	t.Logf("Time now is %v NS\n",fc.Now().UnixNano())
	fc.SetTime(windowStart.Add(time.Minute))
	t.Logf("1 min incremented Time now at %v NS\n",fc.Now().UnixNano())

	for i :=0 ;i <4 ;i++{
		res ,_ := l.Allow("user:1", limit)
		t.Logf("req:%d Allowed?: %v Remaining: %v\n" ,i+1,res.Allowed,res.Remaining )
	}
	//move the clock 45 sec in the current Window
	fc.SetTime(windowStart.Add(time.Minute+45*time.Second))
	t.Logf("1 min 45 Sec incremented Time now at %vNS\n",fc.Now().UnixNano())

	//send another req
	res ,_ := l.Allow("user:1", limit)
	t.Logf("Final req  Allowed?: %v Remaining: %v\n" ,res.Allowed,res.Remaining )
	if !res.Allowed {
    t.Errorf("expected allowed at 45s, got denied")
}
if res.Remaining != 5 {
    t.Errorf("expected remaining=5, got %d", res.Remaining)
}
}

func TestAllow_Concurent (t *testing.T){
	fc := &FakeClock{}
	fc.SetTime(time.Unix(0,0))
	l :=NewLimiter(newMemoryStore(),fc)
	limit :=Limit{Rate:10, Window:time.Minute}

	const goroutines = 50
	var wg sync.WaitGroup
	var allowed atomic.Int64
	for i :=0 ; i<goroutines ;i++{
		wg.Add(1)
		go func (){
			defer wg.Done()
			res,_:= l.Allow("user:1",limit)
			if res.Allowed{
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if allowed.Load() > 10 {
    t.Errorf("expected 10 request to pass, got %d", allowed.Load())
    // NOTE: memoryStore does not provide atomic read-modify-write guarantees
    // under concurrent load. This test is expected to demonstrate the limitation.
    // True concurrent correctness requires the Redis store with Lua script atomicity.
	}else {
		t.Logf("expected only 10 request to pass, got %d", allowed.Load())
	}

}
