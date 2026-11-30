package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/truora/minidyn/interpreter/language"
)

// Parity for the text of a syntax error (#188). DynamoDB Local words every one as
// `Invalid <X>Expression: Syntax error; token: "<token>", near: "<context>"`, for every kind of
// expression and in every operation that reads one: the token is the first one the grammar cannot
// take (<EOF> at the end of the text), and near runs from the token before it to the end of the
// token after it, or to the end of the text. The comparison is of the whole message, so the label,
// the token and the context all have to match.

// syntaxConditions are texts of a condition, a filter and a key condition that do not parse, and
// some that do, which no operation rejects as syntax.
var syntaxConditions = []string{
	"a = = :v", "a", "a = :v AND", "AND a = :v", "a = :v AND OR b = :v", "a = :v b", "NOT", "NOT NOT",
	"(a = :v", "a = :v)", "a BETWEEN :v", "a BETWEEN :v AND", "a BETWEEN AND :v", "a BETWEEN :v :v",
	"a IN", "a IN (", "a IN (:v", "a IN ()", "a IN (:v,)", "a IN :v", "a <> ", "a ! :v", "a == :v",
	"attribute_exists", "attribute_exists(a", "attribute_exists(a))", "attribute_exists a", "attribute_exists()",
	"size(a) = ", "size", "size(", "a.b. = :v", "a[ = :v", "a[x] = :v", "a[ x ] = :v", "a[1 = :v", "a[01] = :v",
	"a[007] = :v", "a[-1] = :v", "a = :v ,", "a = :v;", "a = 'x", "a = $x", "a = :", "a = #", "a = ::v", "a = :v:w",
	"(a = :v) = :v", "a = :v = :v", "a < :v < :v", "a + :v = :v", "a = :v + :v", "contains(a,)", "contains(,a)",
	"contains(a b)", "a NOT IN (:v)", "a NOT = :v", "a = NOT :v", "1 = 1", "a = 1", "1a = :v", "_a = :v",
	"a-b = :v", "a.AND = :v", "AND.a = :v", "a AND = :v", "é = :v", "a = :v AND (", "a = :v AND )", "()", "(", ")",
	",", "a , b", "= :v", ":v", "  = x", "  FOO a", " ", "a = :v b   ", "(a)", "NOT (a)", "(a) AND (b = :v)",
	"(a) = :v AND", "a = (b = :v)", "a BETWEEN :v AND (:v = :v)",
	// A tab, a newline and a carriage return are white space, so the token and the context keep them;
	// a double quote is a token no rule takes.
	"a\t= = :v", "a\n= = :v", "a = =\r:v", "a = = \t:v", "a = :v\t b", "a = :v\n", "a = :v\nAND", "a = :v\t,",
	"a = :v\"", "\"a\" = :v", "a = \"x\"", "a = = \"x\"", "a = :v \"", "a = :v AND\n",
}

// syntaxUpdates are texts of an update expression that do not parse.
var syntaxUpdates = []string{
	"SET", "SET n = =", "SET a = :v,", "SET a", "SET a = ", "REMOVE", "ADD", "DELETE", "SET a = :v b = :v",
	"SET a = (:v", "SET a.b. = :v", "FOO a", "SET a = :v)", "SET a = :v, = x", "SET a = $", "SET a = a b c d e f",
	"SET a = :v + ", "SET a = :v ,", "SET a = :v , ,", "SET a = :v,b", "REMOVE a,", "REMOVE a b", "REMOVE a = :v",
	"SET a = if_not_exists(a,", "SET a = if_not_exists(a,:v", "SET a = if_not_exists(,:v)", "SET a = list_append(:v :v)",
	"SET a = :v - - :v", "ADD a :v b", "ADD a", "ADD a, b", "ADD a = :v", "DELETE a :v :v", "SET a = :v REMOVE",
	"SET a = :v + :v + :v", "SET a = -:v", "SET (a) = :v", "SET a + :v = :v", "SET a = if_not_exists(b, :v + :v)",
	"SET a = :v SET", "SET a = :v SET b", "SET #a = :v SET b = :v", "SET a = :v SET b = :v", "SET a = :v SET b = :x",
	"SET #a = :v SET b = :v REMOVE c REMOVE d", "SET a = :v SET b = :v b", "SET a = :v, REMOVE b", "SET a = :v ,, b = :v", "SET a = b = :v",
	"SET a = :v < :v", "SET a b = :v", "SET a, b = :v", ", SET a = :v", "a = :v", ":v", "SET :v = :v", "SET 1 = :v",
	"SET a = 1", "SET a = :v, SET b = :v", "SET a = foo(", "SET a = foo()", "SET a = foo(:v,)", "SET a.1 = :v",
	"SET a.[1] = :v", "SET a[1]b = :v", "SET a = :v.b", "SET a[01] = :v", "set a = = x", "SET SET = :v", "  ",
	"SET a = ()", "SET a = (:v))", "ADD a size(b)", "ADD a (:v)",
	// A parenthesized sum is a whole value: it takes no operator after it, and nothing after an
	// operator is a sum.
	"SET a = :w - (n - :w)", "SET a = :w - (n + :w)", "SET a = :w + (n + :w)", "SET a = (n + :w) + :w",
	"SET a = (n + :w) - :w", "SET a = (n + (a + :w))", "SET a = ((n + :w) + :w)", "SET a = (n + :w + :w)",
	"SET a = ((n + :w) + (a + :w))", "SET a = (n + :w) + (a + :w)", "SET a = (n",
	"SET a\t= = :v", "SET a\n= = :v", "SET a = =\r:v", "SET a = :v\t,", "SET a = :v\n,", "SET a = \"x\"",
	"SET \"a\" = :v", "SET a = :v, \"b\"", "SET a = :v\"", "REMOVE a\t,", "REMOVE a\n b\tc", "ADD a\t:v\tb",
}

// syntaxProjections are texts of a projection expression that do not parse.
var syntaxProjections = []string{
	"a,", ",a", "a b", "a.", "a..b", "(a)", "a[", "a[1", "a[x]", "a[1]]", "#", ":v", "a = b", "a,,b", "a.b c", "#n.",
	"a[1].", "size(a)", "a +", "a ,  ", "a[01]", "a[007]", "a[0 1]", "a[ x ]", "a[-1]", "a[]", "a[ ", "  ",
	"a,\tb c", "a,\nb\nc", "a\r,\rb c", "\t", "\n", "a,\"b\"", "\"", "\"a\"", "a[1\t", "a[\t]", "a.\n",
}

// syntaxKeyConditions are texts of a key condition that do not parse, and some that parse and are
// not a valid key condition.
var syntaxKeyConditions = []string{
	"pk", "pk =", "pk = :v AND", "pk = :v AND sk", "pk = :v AND sk =", "pk = :v sk", "(pk = :v", "pk = = :v",
	"pk = :v AND sk BETWEEN :v", "pk = :v AND sk BETWEEN :v AND", "pk = :v AND begins_with(sk",
	"pk = :v AND begins_with(sk,", "pk = :v AND begins_with(sk,:v", "pk = :v AND begins_with sk", "pk = :v AND sk > :v b",
	"pk = :v AND sk BETWEEN AND :v", "pk = :v)", "pk = :v AND (sk = :v", "pk = :v AND sk <> ", "  ", "pk = :v AND",
	// A path as an operand of BETWEEN or of a comparison: not a syntax error.
	"pk = :v AND sk BETWEEN :v AND a.x", "pk = :v AND sk BETWEEN a.x AND :v", "pk = :v AND :v BETWEEN a.x AND :v",
	"pk = :v AND :v BETWEEN :v AND a.x", "pk = :v AND sk BETWEEN :v AND a[1]", "pk = :v AND begins_with(sk, a.x)",
	"pk = :v AND sk = a.x", "pk = :v AND a.x = :v", "pk = :v AND :v = a.x", "pk = :v AND a.x BETWEEN :v AND :v",
	"pk = :v AND begins_with(a.x, :v)", "a[1] = :v AND sk = :v",
	// size() is a number, which begins_with does not take.
	"pk = :v AND begins_with(:v, size(b))", "pk = :v AND begins_with(sk, size(b))", "pk = :v AND begins_with(size(b), :v)",
	"pk\t= = :v", "pk =\n= :v", "pk = :v\r AND", "pk = :v\"", "\"pk\" = :v", "pk = :v AND \"sk\" = :v", "pk = :v\tsk",
}

// acceptedConditions, acceptedUpdates, acceptedProjections and acceptedKeyConditions are texts DynamoDB
// takes. They declare :v, a string, and :w, a number, and the item holds n and size, numbers.
var acceptedConditions = []string{
	"a\t= :v", "a\n= :v", "a =\r:v", "\ta = :v", "a = :v\t", "a = :v AND\tn = :w", "a = :v\r\n AND\n n = :w",
	"size = :w", "size > :w", "attribute_exists(size)", "size(size) > :w", "size(a) = :w AND size = :w",
	"NOT size = :w", "attribute_not_exists(size)", "(size) = :w", "size BETWEEN :w AND :w", "size IN (:w, :w)",
}

var acceptedUpdates = []string{
	"SET a = (n + :w)", "SET a = ((n) + :w)", "SET a = (:w)", "SET a = :w + (n)", "SET a = (n - :w)",
	"SET a = (if_not_exists(n, :w) + :w)", "SET a = :w - (if_not_exists(n, :w))", "SET a = (n)",
	"SET a\t= :v", "SET\na = :v", "SET a = :v\r\nREMOVE b", "\tSET a = :v\t", "SET a = n\t+\n:w",
	"SET size = :w", "REMOVE size", "SET a = size + :w", "SET size = size + :w", "ADD size :w",
}

var acceptedProjections = []string{
	"size", "a,\tb", "a,\nb", "a\r,\rn", "size, a", "a.size", "a[1]\n.size", "\ta\t",
}

var acceptedKeyConditions = []string{
	"pk\t= :v", "pk =\n:v", "pk = :v\r", "pk = :v AND\tsk = :v", "pk = :v AND begins_with(sk,\n:v)",
	"pk = :v AND sk BETWEEN\t:v\nAND :v",
}

// semanticConditions parse, and DynamoDB rejects them for a function or a name, with its own text
// and the label of the expression. minidyn finds them when it evaluates the expression against an
// item, so the table holds one.
var semanticConditions = []string{
	"foo(a)", "a = foo(b)", "foo(a) AND n = :v", "size(a)", "a = :v AND size(n) = :v", "a = if_not_exists(b, :v)",
	"list_append(a, :v)", "name = :v", "NAME = :v", "n = :v AND status = :v",
}

// semanticUpdates are the same for an update expression. A reserved word below the first step of a
// path (a.name) is not checked by minidyn yet.
var semanticUpdates = []string{
	"SET a = foo(:v)", "SET a = size(a)", "SET a = attribute_exists(b)", "SET a = contains(b, :v)", "SET name = :v",
	"REMOVE status", "SET a = if_not_exists(name, :v)", "ADD name :v",
}

// syntaxKeywords are the words of the grammars. Local takes none of them as a name, at the top of a
// path or below it, in any kind of expression: a condition and a projection read an update keyword
// (set, add, remove, delete) as a syntax error, as an update reads and, or, not, in and between. The
// answer is the same for all nine, so the lists of every kind hold the forms of all of them.
var syntaxKeywords = []string{"and", "or", "not", "in", "between", "set", "add", "remove", "delete"}

// keywordForms are the places a keyword can stand in a path.
func keywordForms(keywords []string) []string {
	var forms []string

	for _, k := range keywords {
		forms = append(forms, k, "a."+k, "#n."+k, k+" = :v", "a."+k+" = :v", "#n."+k+" = :v", "a.b."+k, "a[1]."+k, strings.ToUpper(k))
	}

	return forms
}

// updateKeywordForms are keywordForms as the target of a SET.
func updateKeywordForms() []string {
	var forms []string

	for _, f := range keywordForms(syntaxKeywords) {
		forms = append(forms, "SET "+f)
	}

	return forms
}

// pathComparisons are comparisons of a key condition with a path on one side or both: a path with a
// step is a nested attribute, which cannot be a key, and DynamoDB reads the operands left to right,
// so a path first or after a name is "cannot have conditions on nested attributes", and a name
// first with a path after it is "Multiple attribute names used in one condition". The key condition
// of the table has pk as its hash key and sk as its range key; the index has g and sk.
func pathComparisons(hash string) []string {
	var texts []string

	for _, c := range []string{
		"a.b = c.d", "a.b = sk", "sk = a.b", "sk = c.d", "c.d = sk", "a = c.d", "c.d = a", "a.b = c", "c = a.b",
		"a[1] = c.d", "a.b = c[1]", "a.b < c.d", "a.b >= sk", "sk <= a.b", "a = b",
	} {
		texts = append(texts, hash+" = :v AND "+c, c+" AND "+hash+" = :v")
	}

	return texts
}

// syntaxNames declares #n, the name of a text that uses it.
func syntaxNames(text string) map[string]string {
	if strings.Contains(text, "#n") {
		return map[string]string{"#n": "x"}
	}

	return nil
}

// syntaxValues declares the :v placeholder of a text that uses it: Local reports a syntax error
// before an unused value, but not every front end of minidyn does yet.
func syntaxValues(text string) map[string]dynamodbtypes.AttributeValue {
	values := map[string]dynamodbtypes.AttributeValue{}

	if strings.Contains(text, ":v") {
		values[":v"] = fzS("x")
	}

	if strings.Contains(text, ":w") {
		values[":w"] = fzN("1")
	}

	if len(values) == 0 {
		return nil
	}

	return values
}

// syntaxTextRun sends each text with send, and lists what each answered. An item is stored first,
// so a request that parses is evaluated against it.
func syntaxTextRun(texts []string, send func(ctx context.Context, client *dynamodb.Client, text string) error) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()
		ctx := context.Background()

		item := fuzzKey("a", "1")
		item["n"] = fzN("1")
		item["size"] = fzN("1")
		fuzzSetup(ctx, t, client, item)

		var out strings.Builder

		for _, text := range texts {
			fmt.Fprintf(&out, "%q: %s\n", text, fuzzErrString(send(ctx, client, text)))
		}

		return out.String()
	}
}

func TestE2E_SyntaxErrorText(t *testing.T) {
	table, key := fuzzTable, fuzzKey("a", "1")
	optional := func(s string) *string { return &s }

	conditions := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"PutItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: &table, Item: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"DeleteItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"UpdateItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional("REMOVE zz"), ConditionExpression: optional(text),
				ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"TransactConditionCheck": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
		"ScanFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: &table, FilterExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"QueryFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			values := syntaxValues(text)
			if values == nil {
				values = map[string]dynamodbtypes.AttributeValue{}
			}

			values[":p"] = fzS("a")

			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: optional("pk = :p"), FilterExpression: optional(text),
				ExpressionAttributeValues: values, ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
	}

	for name, send := range conditions {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, syntaxTextRun(syntaxConditions, send))
		})

		t.Run(name+"Semantic", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(semanticConditions, send))
		})

		t.Run(name+"Accepted", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(acceptedConditions, send))
		})

		t.Run(name+"Keywords", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(keywordForms(syntaxKeywords), send))
		})
	}

	updates := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"UpdateItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"TransactUpdate": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
	}

	for name, send := range updates {
		t.Run(name, func(t *testing.T) {
			RunE2E(t, syntaxTextRun(syntaxUpdates, send))
		})

		t.Run(name+"Semantic", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(semanticUpdates, send))
		})

		t.Run(name+"Accepted", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(acceptedUpdates, send))
		})

		t.Run(name+"Keywords", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(updateKeywordForms(), send))
		})
	}

	projections := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"GetItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)})

			return err
		},
		"BatchGetItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				table: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)},
			}})

			return err
		},
		"TransactGetItems": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
				Get: &dynamodbtypes.Get{TableName: &table, Key: key, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)},
			}}})

			return err
		},
		"Scan": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)})

			return err
		},
		"Query": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: optional("pk = :p"), ProjectionExpression: optional(text),
				ExpressionAttributeNames:  syntaxNames(text),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": fzS("a")},
			})

			return err
		},
	}

	for name, send := range projections {
		t.Run(name+"Projection", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(syntaxProjections, send))
		})

		t.Run(name+"ProjectionAccepted", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(acceptedProjections, send))
		})

		t.Run(name+"ProjectionKeywords", func(t *testing.T) {
			RunE2E(t, syntaxTextRun(keywordForms(syntaxKeywords), send))
		})
	}

	queryKey := func(ctx context.Context, client *dynamodb.Client, text string) error {
		_, err := client.Query(ctx, &dynamodb.QueryInput{
			TableName: &table, KeyConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
		})

		return err
	}

	t.Run("QueryKeyCondition", func(t *testing.T) {
		RunE2E(t, syntaxTextRun(syntaxKeyConditions, queryKey))
	})

	t.Run("QueryKeyConditionAccepted", func(t *testing.T) {
		RunE2E(t, syntaxTextRun(acceptedKeyConditions, queryKey))
	})

	t.Run("QueryKeyConditionPaths", func(t *testing.T) {
		RunE2E(t, syntaxTextRun(pathComparisons("pk"), queryKey))
	})

	t.Run("QueryGSIKeyConditionPaths", func(t *testing.T) {
		RunE2E(t, syntaxTextRun(pathComparisons("g"), func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, IndexName: optional(fuzzGSI), KeyConditionExpression: optional(text),
				ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		}))
	})
}

// The texts above that DynamoDB takes pass minidyn's syntax check: the lists are the reverse of
// the errors, which the parity tests compare, so a text Local accepts is not rejected here. It needs
// no Docker.
func TestSyntaxCheckAcceptsTheValidLists(t *testing.T) {
	lists := []struct {
		kind  language.SyntaxKind
		texts []string
	}{
		{language.ConditionSyntax, acceptedConditions},
		{language.ConditionSyntax, semanticConditions},
		{language.ConditionSyntax, acceptedKeyConditions},
		{language.UpdateSyntax, acceptedUpdates},
		{language.UpdateSyntax, semanticUpdates},
		{language.ProjectionSyntax, acceptedProjections},
	}

	for _, list := range lists {
		for _, text := range list.texts {
			if got := language.CheckSyntax(list.kind, text); got != "" {
				t.Errorf("CheckSyntax(%d, %q) = %s, want no syntax error", list.kind, text, got)
			}
		}
	}
}
