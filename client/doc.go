// Package client sends messages to an event-streaming-broker cluster and reads them back.
//
// A [Client] finds the leader on its own and follows it after a failover. From a client, create a
// [Producer] to send messages and a [Consumer] to read them as part of a group.
//
// A [Producer] retries until its delivery timeout, and the broker stores a retried batch once. A
// [Consumer] delivers at least once: messages read since the last [Consumer.Commit] come again after
// a crash or a rebalance, so handle a message before committing it.
//
// A Client, Producer or Consumer may be used by several goroutines at once. Close producers and
// consumers before the client they came from.
package client
