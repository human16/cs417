/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import "testing"

func TestExample(t *testing.T) {
	ck := MakeClerk([]string{"localhost:9001"})
	_ = ck
	t.Log("stub test, replace with your own")
}
