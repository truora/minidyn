package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	tablePrefix   = "m224-"
	targetPrefix  = "DynamoDB_20120810."
	maxRecorded   = 16 * 1024
	activeTimeout = 40 * time.Minute
)

// Exchange is one request and its answer, as recorded in the case's JSON file.
type Exchange struct {
	Time      string `json:"time"`
	Target    string `json:"target"`
	Request   string `json:"request"`
	Status    int    `json:"status"`
	RequestID string `json:"requestId,omitempty"`
	Response  string `json:"response"`
	Error     string `json:"error,omitempty"`
	// DurationMs is how long the call took, so a slow or retried-looking call shows.
	DurationMs int64 `json:"durationMs"`
}

// Record is the JSON file a case leaves behind.
type Record struct {
	Case   string `json:"case"`
	Issue  string `json:"issue"`
	Engine string `json:"engine"`
	Region string `json:"region"`
	// Tool is the git version of the probe tool that wrote the record.
	Tool      string   `json:"tool"`
	StartedAt string   `json:"startedAt"`
	Notes     []string `json:"notes"`
	// Warnings lists answers that may be transient (5xx, throttling): a verdict must not
	// rest on one of them without a spaced repeat.
	Warnings  []string   `json:"warnings,omitempty"`
	Failure   string     `json:"failure,omitempty"`
	Exchanges []Exchange `json:"exchanges"`
}

// runEngine and toolVersion are set by main and stamped on every record.
var (
	runEngine   = engineReal
	toolVersion = "unknown"
)

// redactedAccount replaces the account ID of the caller in saved records.
const redactedAccount = "111122223333"

// ownTableARN finds the account ID in the ARN of a table this tool created.
var ownTableARN = regexp.MustCompile(`arn:aws:dynamodb:[a-z0-9-]+:([0-9]{12}):table/` + tablePrefix)

// Probe is what a case's Run receives.
type Probe struct {
	ctx    context.Context
	cl     *client
	c      Case
	rec    Record
	tables []string
}

// Resp is a decoded answer.
type Resp struct {
	Status int
	Raw    string
	JSON   map[string]any
	// Type is the error code without its namespace ("ValidationException"), empty on success.
	Type    string
	Message string
}

// OK reports a 200.
func (r Resp) OK() bool { return r.Status == 200 }

// Short is "200" or "400 ValidationException: message", for notes.
func (r Resp) Short() string {
	if r.OK() {
		return "200"
	}

	return fmt.Sprintf("%d %s: %s", r.Status, r.Type, r.Message)
}

type fatal struct{ msg string }

func newProbe(ctx context.Context, cl *client, c Case) *Probe {
	return &Probe{
		ctx: ctx,
		cl:  cl,
		c:   c,
		rec: Record{
			Case:      c.Name,
			Issue:     c.Issue,
			Engine:    runEngine,
			Tool:      toolVersion,
			Region:    cl.region,
			StartedAt: time.Now().UTC().Format(time.RFC3339),
		},
	}
}

func (p *Probe) run() (ok bool) {
	defer p.dropTables()

	defer func() {
		if r := recover(); r != nil {
			ok = false

			if f, isFatal := r.(fatal); isFatal {
				p.rec.Failure = f.msg
			} else {
				p.rec.Failure = fmt.Sprint(r)
			}

			p.Note("ABORTED: %s", p.rec.Failure)
		}
	}()

	p.c.Run(p)

	return true
}

// save writes the record, with the caller's account ID replaced by redactedAccount (same
// length, so recorded sizes still hold).
func (p *Probe) save(dir string) error {
	data, err := json.MarshalIndent(p.rec, "", "  ")
	if err != nil {
		return err
	}

	if m := ownTableARN.FindSubmatch(data); m != nil {
		data = bytes.ReplaceAll(data, m[1], []byte(redactedAccount))
	}

	return os.WriteFile(filepath.Join(dir, p.c.Name+".json"), data, 0o600)
}

// Note records an observation; it is printed and saved.
func (p *Probe) Note(format string, args ...any) {
	p.rec.Notes = append(p.rec.Notes, fmt.Sprintf(format, args...))
}

// Fatalf stops the case; its tables are still deleted.
func (p *Probe) Fatalf(format string, args ...any) {
	panic(fatal{msg: fmt.Sprintf(format, args...)})
}

// Call sends DynamoDB_20120810.<op> with body (see encodeBody).
func (p *Probe) Call(op string, body any) Resp {
	return p.CallTarget(targetPrefix+op, false, body)
}

// MustCall is Call that stops the case unless the answer is a 200.
func (p *Probe) MustCall(op string, body any) Resp {
	r := p.Call(op, body)
	if !r.OK() {
		p.Fatalf("%s: %s", op, r.Short())
	}

	return r
}

// CallTarget sends body with any X-Amz-Target; omitTarget sends no header.
func (p *Probe) CallTarget(target string, omitTarget bool, body any) Resp {
	data, err := encodeBody(body)
	if err != nil {
		p.Fatalf("encode body: %v", err)
	}

	start := time.Now()
	ex := Exchange{Time: start.UTC().Format(time.RFC3339Nano), Target: target, Request: clip(string(data))}

	if omitTarget {
		ex.Target = "(no X-Amz-Target header)"
	}

	// No automatic resend: a write that reached DynamoDB before the connection failed would
	// be applied twice (or spend a ClientRequestToken). A transport error stops the case.
	raw, err := p.cl.send(p.ctx, target, omitTarget, data)
	ex.DurationMs = time.Since(start).Milliseconds()

	if err != nil {
		ex.Error = err.Error()
		p.rec.Exchanges = append(p.rec.Exchanges, ex)
		p.Fatalf("send %s: %v", target, err)
	}

	ex.Status = raw.Status
	ex.RequestID = raw.RequestID
	ex.Response = clip(string(raw.Body))
	p.rec.Exchanges = append(p.rec.Exchanges, ex)

	r := Resp{Status: raw.Status, Raw: string(raw.Body)}
	_ = json.Unmarshal(raw.Body, &r.JSON)

	if !r.OK() && r.JSON != nil {
		t, _ := r.JSON["__type"].(string)
		if i := strings.LastIndex(t, "#"); i >= 0 {
			t = t[i+1:]
		}

		r.Type = t

		if m, ok := r.JSON["message"].(string); ok {
			r.Message = m
		} else if m, ok := r.JSON["Message"].(string); ok {
			r.Message = m
		}
	}

	if r.Status >= 500 || strings.Contains(r.Type, "Throttl") || strings.Contains(r.Type, "ThroughputExceeded") {
		p.rec.Warnings = append(p.rec.Warnings, fmt.Sprintf(
			"exchange %d (%s): %s; may be transient, repeat it spaced before trusting it",
			len(p.rec.Exchanges)-1, ex.Target, r.Short()))
	}

	return r
}

// Repeat sends the same request n times, gap apart, all recorded, and notes how many
// answers fell in each group of summarize (for example "400 ValidationException: ..." or
// "LEK" / "no LEK"). Use it for any verdict about order, randomness or a 5xx.
func (p *Probe) Repeat(n int, gap time.Duration, label, op string, body any, summarize func(Resp) string) map[string]int {
	if summarize == nil {
		summarize = Resp.Short
	}

	tally := map[string]int{}
	order := []string{}

	for i := range n {
		if i > 0 && gap > 0 {
			time.Sleep(gap)
		}

		k := summarize(p.Call(op, body))
		if tally[k] == 0 {
			order = append(order, k)
		}

		tally[k]++
	}

	for _, k := range order {
		p.Note("%s: %dx of %d: %s", label, tally[k], n, k)
	}

	return tally
}

func clip(s string) string {
	if len(s) <= maxRecorded {
		return s
	}

	return fmt.Sprintf("%s ...[%d bytes in all, clipped]... %s", s[:maxRecorded/2], len(s), s[len(s)-1024:])
}

var unsafeName = regexp.MustCompile(`[^a-zA-Z0-9_.-]+`)

// TableName returns a fresh table name for this case: m224-<case>-<suffix>-<random>.
func (p *Probe) TableName(suffix string) string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)

	base := unsafeName.ReplaceAllString(p.c.Name, "")
	if len(base) > 120 {
		base = base[:120]
	}

	name := tablePrefix + base
	if suffix != "" {
		name += "-" + suffix
	}

	return name + "-" + hex.EncodeToString(b)
}

// CreateTable sends CreateTable (body must carry TableName), remembers the table for
// deletion and waits until it and its indexes are ACTIVE. It stops the case on an error.
func (p *Probe) CreateTable(name string, body any, indexes ...string) Resp {
	// Tracked before the call: a table whose CreateTable failed in transit still gets deleted.
	p.tables = append(p.tables, name)

	r := p.Call("CreateTable", body)
	if !r.OK() {
		p.Fatalf("CreateTable %s: %s", name, r.Short())
	}

	p.WaitActive(name, indexes...)

	return r
}

// TrackTable makes sure a table this case created by hand (to probe CreateTable itself) is
// deleted at the end.
func (p *Probe) TrackTable(name string) {
	p.tables = append(p.tables, name)
}

// SimpleTable creates a pay-per-request table keyed by pk (S), and sk (S) when withSort.
func (p *Probe) SimpleTable(suffix string, withSort bool) string {
	name := p.TableName(suffix)

	attrs := `[{"AttributeName":"pk","AttributeType":"S"}]`
	keys := `[{"AttributeName":"pk","KeyType":"HASH"}]`

	if withSort {
		attrs = `[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}]`
		keys = `[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]`
	}

	p.CreateTable(name, fmt.Sprintf(`{"TableName":%q,"AttributeDefinitions":%s,"KeySchema":%s,"BillingMode":"PAY_PER_REQUEST"}`,
		name, attrs, keys))

	return name
}

// Describe returns DescribeTable's Table object. The call is recorded like any other.
func (p *Probe) Describe(name string) map[string]any {
	r := p.Call("DescribeTable", map[string]any{"TableName": name})

	if !r.OK() {
		p.Fatalf("DescribeTable %s: %s", name, r.Short())
	}

	t, _ := r.JSON["Table"].(map[string]any)

	return t
}

// TableARN returns the ARN of a table.
func (p *Probe) TableARN(name string) string {
	arn, _ := p.Describe(name)["TableArn"].(string)
	if arn == "" && runEngine == engineMinidyn {
		// minidyn describes no TableArn; it ignores the region and account of an ARN.
		arn = fmt.Sprintf("arn:aws:dynamodb:%s:000000000000:table/%s", p.cl.region, name)
		p.Note("DescribeTable has no TableArn on minidyn; using %s", arn)
	}

	if arn == "" {
		p.Fatalf("DescribeTable %s returned no TableArn", name)
	}

	return arn
}

// WaitActive polls DescribeTable (recorded) until the table and every global index are
// ACTIVE, no index is backfilling, and every index named in want is listed: right after an
// UpdateTable a stale description may not show the new index yet.
func (p *Probe) WaitActive(name string, want ...string) {
	deadline := time.Now().Add(activeTimeout)

	for {
		if t := p.Describe(name); tableActive(t) && hasIndexes(t, want) {
			return
		}

		if time.Now().After(deadline) {
			p.Fatalf("table %s not ACTIVE after %s", name, activeTimeout)
		}

		time.Sleep(5 * time.Second)
	}
}

func hasIndexes(t map[string]any, want []string) bool {
	seen := map[string]bool{}

	for _, kind := range []string{"GlobalSecondaryIndexes", "LocalSecondaryIndexes"} {
		list, _ := t[kind].([]any)
		for _, ix := range list {
			m, _ := ix.(map[string]any)
			n, _ := m["IndexName"].(string)
			seen[n] = true
		}
	}

	for _, n := range want {
		if !seen[n] {
			return false
		}
	}

	return true
}

func tableActive(t map[string]any) bool {
	if t["TableStatus"] != "ACTIVE" {
		return false
	}

	gsis, _ := t["GlobalSecondaryIndexes"].([]any)
	for _, g := range gsis {
		gm, _ := g.(map[string]any)
		if gm["IndexStatus"] != "ACTIVE" {
			return false
		}

		if b, _ := gm["Backfilling"].(bool); b {
			return false
		}
	}

	return true
}

// dropTables deletes every table the case created (not recorded: cleanup, not evidence).
func (p *Probe) dropTables() {
	for _, name := range p.tables {
		for range 60 {
			raw, err := p.cl.send(p.ctx, targetPrefix+"DeleteTable", false, []byte(fmt.Sprintf(`{"TableName":%q}`, name)))
			if err == nil && (raw.Status == 200 || strings.Contains(string(raw.Body), "ResourceNotFoundException")) {
				break
			}

			// A table being created or updated cannot be deleted yet.
			time.Sleep(10 * time.Second)
		}
	}
}

// deleteLeftovers deletes the m224- tables a crashed run left behind. A table created less
// than minAge ago is kept: it may belong to a probe that is still running.
func deleteLeftovers(ctx context.Context, cl *client, minAge time.Duration) {
	for _, n := range listProbeTables(ctx, cl) {
		raw, err := cl.send(ctx, targetPrefix+"DescribeTable", false, []byte(fmt.Sprintf(`{"TableName":%q}`, n)))
		if err != nil || raw.Status != 200 {
			fmt.Println("describe", n, raw.Status, err)

			continue
		}

		var d struct {
			Table struct{ CreationDateTime float64 }
		}

		_ = json.Unmarshal(raw.Body, &d)

		created := time.Unix(int64(d.Table.CreationDateTime), 0)
		if age := time.Since(created); age < minAge {
			fmt.Printf("keep %s (created %s ago)\n", n, age.Round(time.Second))

			continue
		}

		r, err := cl.send(ctx, targetPrefix+"DeleteTable", false, []byte(fmt.Sprintf(`{"TableName":%q}`, n)))
		fmt.Println("delete", n, r.Status, err)
	}
}

// listProbeTables lists the tables whose name starts with the probe prefix.
func listProbeTables(ctx context.Context, cl *client) []string {
	var names []string

	start := ""

	for {
		body := `{}`
		if start != "" {
			body = fmt.Sprintf(`{"ExclusiveStartTableName":%q}`, start)
		}

		raw, err := cl.send(ctx, targetPrefix+"ListTables", false, []byte(body))
		if err != nil || raw.Status != 200 {
			fmt.Fprintln(os.Stderr, "ListTables:", err, string(raw.Body))

			return names
		}

		var out struct {
			TableNames             []string
			LastEvaluatedTableName string
		}

		_ = json.Unmarshal(raw.Body, &out)

		for _, n := range out.TableNames {
			if strings.HasPrefix(n, tablePrefix) {
				names = append(names, n)
			}
		}

		if out.LastEvaluatedTableName == "" {
			return names
		}

		start = out.LastEvaluatedTableName
	}
}

// Raw is JSON text that Obj and Arr embed as is.
type Raw string

// Obj builds a JSON object with keys in the given order: Obj("a", 1, "b", Raw(`null`)).
func Obj(kv ...any) Raw {
	if len(kv)%2 != 0 {
		panic("Obj needs key/value pairs")
	}

	var sb strings.Builder

	sb.WriteByte('{')

	for i := 0; i < len(kv); i += 2 {
		if i > 0 {
			sb.WriteByte(',')
		}

		k, _ := json.Marshal(kv[i])
		sb.Write(k)
		sb.WriteByte(':')
		sb.WriteString(string(jsonValue(kv[i+1])))
	}

	sb.WriteByte('}')

	return Raw(sb.String())
}

// Arr builds a JSON array of the given values.
func Arr(vs ...any) Raw {
	parts := make([]string, len(vs))
	for i, v := range vs {
		parts[i] = string(jsonValue(v))
	}

	return Raw("[" + strings.Join(parts, ",") + "]")
}

func jsonValue(v any) Raw {
	if r, ok := v.(Raw); ok {
		return r
	}

	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}

	return Raw(b)
}

// S builds a string attribute value.
func S(v string) Raw { return Obj("S", v) }

// N builds a number attribute value.
func N(v string) Raw { return Obj("N", v) }

// B builds a binary attribute value.
func B(v []byte) Raw { return Obj("B", v) }

// BOOL builds a boolean attribute value.
func BOOL(v bool) Raw { return Obj("BOOL", v) }

// Pretty indents a JSON value for a note, clipped to 600 characters.
func Pretty(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}

	s := string(b)
	if len(s) > 600 {
		s = s[:600] + "..."
	}

	return s
}
