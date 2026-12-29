// Command probe-real sends raw DynamoDB JSON requests to real DynamoDB and records each
// request and response, to verify minidyn's intentional divergences from DynamoDB Local
// (issue #224). The results are in docs/verification/.
//
// Usage:
//
//	go run ./tools/probe-real -profile minidyn-user -region us-east-2 -out /tmp/probes -case '^R2Cap'
//	go run ./tools/probe-real -list
//	go run ./tools/probe-real -cleanup
//
// With -engine minidyn the same requests go to an in-process minidyn server, and with
// -engine local to DynamoDB Local, so the records of one case can be compared request by
// request across engines.
//
// A record is evidence, so the tool keeps it complete:
//   - Every call is recorded, table polls included, with its time, duration and request ID.
//   - Nothing is resent: a write that failed in transit may have been applied, so a
//     transport error stops the case.
//   - A 5xx or throttling answer is listed under the record's warnings, to be repeated
//     before it is trusted.
//   - Probe.Repeat sends one request n times and notes the tally of its answers. Use it for
//     any claim about order or randomness.
//   - Each record names its engine and the git version of the tool, and the caller's
//     account ID in table ARNs is replaced with 111122223333.
//
// Cases named R2... are the second round, which repeats each claim; the others are the
// first round. Those named R3... record the error texts of issue #341, and those named R4...
// settle the 1 MB page and the integer values of #466, the index units of #464, and the order of the
// request enums of #463.
//
// Every table a probe creates is named with the prefix "m224-" and deleted when the probe
// ends. -cleanup deletes any that a crashed run left behind: only those created over
// -cleanup-age ago, an hour by default, so it never takes a table from a running probe.
package main
