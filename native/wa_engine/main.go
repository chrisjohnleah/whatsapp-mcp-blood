package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"sync"
	"unsafe"
)

var (
	globalMu     sync.RWMutex
	globalEngine *Engine
)

func getEngine() *Engine {
	globalMu.RLock()
	defer globalMu.RUnlock()
	return globalEngine
}

//export wa_engine_init
func wa_engine_init(configJSON *C.char) *C.char {
	raw := ""
	if configJSON != nil {
		raw = C.GoString(configJSON)
	}
	eng, err := initEngine(raw)
	if err != nil {
		return C.CString(errJSON(err.Error()))
	}
	globalMu.Lock()
	prev := globalEngine
	globalEngine = eng
	globalMu.Unlock()
	if prev != nil {
		prev.Stop()
	}
	return C.CString(okJSON())
}

//export wa_engine_start
func wa_engine_start() *C.char {
	eng := getEngine()
	if eng == nil {
		return C.CString(errJSON("engine not initialized"))
	}
	if err := eng.Start(); err != nil {
		return C.CString(errJSON(err.Error()))
	}
	return C.CString(okJSON())
}

//export wa_engine_stop
func wa_engine_stop() *C.char {
	globalMu.RLock()
	eng := globalEngine
	globalMu.RUnlock()
	if eng != nil {
		eng.Stop()
	}
	return C.CString(okJSON())
}

//export wa_engine_status
func wa_engine_status() *C.char {
	eng := getEngine()
	if eng == nil {
		return C.CString(marshalJSON(newConnectionManager(false).snapshot()))
	}
	return C.CString(marshalJSON(eng.Status()))
}

//export wa_engine_call
func wa_engine_call(action *C.char, payloadJSON *C.char) *C.char {
	if action == nil {
		return C.CString(errJSON("action is required"))
	}
	eng := getEngine()
	if eng == nil {
		return C.CString(errJSON("engine not initialized"))
	}
	act := C.GoString(action)
	payload := ""
	if payloadJSON != nil {
		payload = C.GoString(payloadJSON)
	}
	return C.CString(eng.Call(act, payload))
}

//export wa_engine_poll_event
func wa_engine_poll_event(timeoutMS C.int) *C.char {
	eng := getEngine()
	if eng == nil {
		return nil
	}
	evt, ok := eng.PollEvent(int(timeoutMS))
	if !ok {
		return nil
	}
	return C.CString(evt)
}

//export wa_engine_free
func wa_engine_free(ptr *C.char) {
	if ptr != nil {
		C.free(unsafe.Pointer(ptr))
	}
}

func main() {}
