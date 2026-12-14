package server

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The differential test compares the two front ends with each other, so an expression, a placeholder
// map or a flag that both stop passing to the engine on one operation is invisible to it. These
// cases send the same request through every operation that takes expressions, on both front ends, and
// assert the answer DynamoDB Local gives, written out.

// seedItems creates the table items (key id) with the item 001 holding the string a and the number n.
func seedItems(t *testing.T, f dfFront) {
	t.Helper()

	createWritesReadsTable(t, f, "items")

	_, err := f.PutItem(bg, &dynamodb.PutItemInput{
		TableName: aws.String("items"),
		Item:      map[string]ddbtypes.AttributeValue{"id": avS("001"), "a": avS("A"), "n": avN("5")},
	})
	require.NoError(t, err)
}

// expressionCase is one request: want is the text of the ValidationException it raises, or empty
// when it succeeds.
type expressionCase struct {
	name string
	call func(f dfFront) error
	want string
}

func expressionCases() []expressionCase {
	items := aws.String("items")
	key := map[string]ddbtypes.AttributeValue{"id": avS("001")}
	empty := aws.String("")
	noNames := map[string]string{}
	noValues := map[string]ddbtypes.AttributeValue{}
	one := map[string]ddbtypes.AttributeValue{":v": avS("A")}

	const (
		emptyNames  = "ExpressionAttributeNames must not be empty"
		emptyValues = "ExpressionAttributeValues must not be empty"
	)

	emptyText := func(label string) string { return "Invalid " + label + ": The expression can not be empty;" }
	syntax := func(label, token, near string) string {
		return "Invalid " + label + `: Syntax error; token: "` + token + `", near: "` + near + `"`
	}
	transact := func(f dfFront, item ddbtypes.TransactWriteItem) error {
		_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})

		return err
	}
	batchGet := func(f dfFront, k ddbtypes.KeysAndAttributes) error {
		k.Keys = []map[string]ddbtypes.AttributeValue{key}
		_, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{"items": k}})

		return err
	}
	transactGet := func(f dfFront, g ddbtypes.Get) error {
		g.TableName, g.Key = items, key
		_, err := f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &g}}})

		return err
	}

	return []expressionCase{
		// An expression sent as "" is not an absent one, and a names or values map sent as {} is an
		// error when the request has an expression.
		{"GetItem projection sent empty", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ProjectionExpression: empty})
			return err
		}, emptyText("ProjectionExpression")},
		{"GetItem names sent empty", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ProjectionExpression: aws.String("a"), ExpressionAttributeNames: noNames})
			return err
		}, emptyNames},
		{"GetItem names sent empty and no expression", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ExpressionAttributeNames: noNames})
			return err
		}, ""},
		{"GetItem names and no expression", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ExpressionAttributeNames: map[string]string{"#a": "a"}})
			return err
		}, "ExpressionAttributeNames can only be specified when using expressions"},
		{"BatchGetItem projection sent empty", func(f dfFront) error {
			return batchGet(f, ddbtypes.KeysAndAttributes{ProjectionExpression: empty})
		}, emptyText("ProjectionExpression")},
		{"BatchGetItem names sent empty", func(f dfFront) error {
			return batchGet(f, ddbtypes.KeysAndAttributes{ProjectionExpression: aws.String("a"), ExpressionAttributeNames: noNames})
		}, emptyNames},
		{"TransactGetItems projection sent empty", func(f dfFront) error {
			return transactGet(f, ddbtypes.Get{ProjectionExpression: empty})
		}, emptyText("ProjectionExpression")},
		{"TransactGetItems names sent empty", func(f dfFront) error {
			return transactGet(f, ddbtypes.Get{ProjectionExpression: aws.String("a"), ExpressionAttributeNames: noNames})
		}, emptyNames},
		{"PutItem condition sent empty", func(f dfFront) error {
			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: empty})
			return err
		}, emptyText("ConditionExpression")},
		{"PutItem values sent empty", func(f dfFront) error {
			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: aws.String("attribute_exists(id)"), ExpressionAttributeValues: noValues})
			return err
		}, emptyValues},
		{"DeleteItem condition sent empty", func(f dfFront) error {
			_, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: items, Key: key, ConditionExpression: empty})
			return err
		}, emptyText("ConditionExpression")},
		{"DeleteItem names sent empty", func(f dfFront) error {
			_, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: items, Key: key, ConditionExpression: aws.String("attribute_exists(id)"), ExpressionAttributeNames: noNames})
			return err
		}, emptyNames},
		{"UpdateItem update sent empty", func(f dfFront) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: items, Key: key, UpdateExpression: empty})
			return err
		}, emptyText("UpdateExpression")},
		{"UpdateItem update and condition sent empty", func(f dfFront) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: items, Key: key, UpdateExpression: empty, ConditionExpression: empty})
			return err
		}, emptyText("UpdateExpression")},
		{"UpdateItem values sent empty", func(f dfFront) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: items, Key: key, UpdateExpression: empty, ExpressionAttributeValues: noValues})
			return err
		}, emptyValues},
		{"Query key condition sent empty", func(f dfFront) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{TableName: items, KeyConditionExpression: empty})
			return err
		}, emptyText("KeyConditionExpression")},
		{"Query filter sent empty", func(f dfFront) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: items, KeyConditionExpression: aws.String("id = :v"), FilterExpression: empty,
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("001")},
			})
			return err
		}, emptyText("FilterExpression")},
		{"Query projection sent empty", func(f dfFront) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: items, KeyConditionExpression: aws.String("id = :v"), ProjectionExpression: empty,
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("001")},
			})
			return err
		}, emptyText("ProjectionExpression")},
		{"Scan filter sent empty", func(f dfFront) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: items, FilterExpression: empty})
			return err
		}, emptyText("FilterExpression")},
		{"Scan projection sent empty", func(f dfFront) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: items, ProjectionExpression: empty})
			return err
		}, emptyText("ProjectionExpression")},
		{"Scan names sent empty and no expression", func(f dfFront) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: items, ExpressionAttributeNames: noNames})
			return err
		}, ""},
		{"TransactWriteItems condition check sent empty", func(f dfFront) error {
			return transact(f, ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{TableName: items, Key: key, ConditionExpression: empty}})
		}, emptyText("ConditionExpression")},
		{"TransactWriteItems update names sent empty", func(f dfFront) error {
			return transact(f, ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{TableName: items, Key: key, UpdateExpression: aws.String("REMOVE zz"), ExpressionAttributeNames: noNames}})
		}, emptyNames},
		{"TransactWriteItems condition check values sent empty", func(f dfFront) error {
			return transact(f, ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
				TableName: items, Key: key, ConditionExpression: aws.String("attribute_exists(id)"), ExpressionAttributeValues: noValues,
			}})
		}, emptyValues},

		// An expression that does not parse reads the same in every operation.
		{"PutItem syntax", func(f dfFront) error {
			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: one})
			return err
		}, syntax("ConditionExpression", "<EOF>", "AND")},
		{"DeleteItem syntax", func(f dfFront) error {
			_, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: items, Key: key, ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: one})
			return err
		}, syntax("ConditionExpression", "<EOF>", "AND")},
		{"UpdateItem update syntax", func(f dfFront) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: items, Key: key, UpdateExpression: aws.String("SET n = =")})
			return err
		}, syntax("UpdateExpression", "=", "= =")},
		{"UpdateItem condition syntax", func(f dfFront) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{
				TableName: items, Key: key, UpdateExpression: aws.String("REMOVE a"), ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: one,
			})
			return err
		}, syntax("ConditionExpression", "<EOF>", "AND")},
		{"Scan filter syntax", func(f dfFront) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: items, FilterExpression: aws.String("id = :v AND"), ExpressionAttributeValues: one})
			return err
		}, syntax("FilterExpression", "<EOF>", "AND")},
		{"Scan projection syntax", func(f dfFront) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: items, ProjectionExpression: aws.String("a,")})
			return err
		}, syntax("ProjectionExpression", "<EOF>", ",")},
		{"Query key condition syntax", func(f dfFront) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{TableName: items, KeyConditionExpression: aws.String("id = :v id"), ExpressionAttributeValues: one})
			return err
		}, syntax("KeyConditionExpression", "id", ":v id")},
		{"Query filter syntax", func(f dfFront) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: items, KeyConditionExpression: aws.String("id = :v"), FilterExpression: aws.String("a = = :v"), ExpressionAttributeValues: one,
			})
			return err
		}, syntax("FilterExpression", "=", "= = :v")},
		{"Query projection syntax", func(f dfFront) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: items, KeyConditionExpression: aws.String("id = :v"), ProjectionExpression: aws.String("a,"), ExpressionAttributeValues: one,
			})
			return err
		}, syntax("ProjectionExpression", "<EOF>", ",")},
		{"GetItem projection syntax", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ProjectionExpression: aws.String("a,")})
			return err
		}, syntax("ProjectionExpression", "<EOF>", ",")},
		{"BatchGetItem projection syntax", func(f dfFront) error {
			return batchGet(f, ddbtypes.KeysAndAttributes{ProjectionExpression: aws.String("a,")})
		}, syntax("ProjectionExpression", "<EOF>", ",")},
		{"TransactGetItems projection syntax", func(f dfFront) error {
			return transactGet(f, ddbtypes.Get{ProjectionExpression: aws.String("a,")})
		}, syntax("ProjectionExpression", "<EOF>", ",")},
		{"TransactWriteItems update syntax", func(f dfFront) error {
			return transact(f, ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{TableName: items, Key: key, UpdateExpression: aws.String("SET n = =")}})
		}, syntax("UpdateExpression", "=", "= =")},
		{"TransactWriteItems condition check syntax", func(f dfFront) error {
			return transact(f, ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
				TableName: items, Key: key, ConditionExpression: aws.String("id = :v AND"), ExpressionAttributeValues: one,
			}})
		}, syntax("ConditionExpression", "<EOF>", "AND")},

		// A name or a value the expression uses has to be declared. One it does not use is checked for
		// every operation by TestBothFrontEndsRejectUnusedNamesAndValuesOfEveryOperationWithAbsoluteValues.
		{"GetItem undefined name", func(f dfFront) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ProjectionExpression: aws.String("#x")})
			return err
		}, "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"},
		{"Query undefined value", func(f dfFront) error {
			_, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: items, KeyConditionExpression: aws.String("id = :v"), FilterExpression: aws.String("a = :w"),
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("001")},
			})
			return err
		}, "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :w"},
		{"PutItem undefined value", func(f dfFront) error {
			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: aws.String("a = :w")})
			return err
		}, "Invalid ConditionExpression: An expression attribute value used in expression is not defined; attribute value: :w"},
		{"DeleteItem undefined name", func(f dfFront) error {
			_, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: items, Key: key, ConditionExpression: aws.String("attribute_exists(#x)")})
			return err
		}, "Invalid ConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"},
		{"UpdateItem undefined value", func(f dfFront) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: items, Key: key, UpdateExpression: aws.String("SET n = :w")})
			return err
		}, "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :w"},
		{"TransactWriteItems undefined name", func(f dfFront) error {
			return transact(f, ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
				TableName: items, Key: key, ConditionExpression: aws.String("attribute_exists(#x)"),
			}})
		}, "Invalid ConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"},
	}
}

func TestBothFrontEndsAnswerEveryExpressionOfEveryOperationWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			for _, tt := range expressionCases() {
				t.Run(tt.name, func(t *testing.T) {
					f := build()
					seedItems(t, f)

					err := tt.call(f)
					if tt.want == "" {
						require.NoError(t, err)

						return
					}

					requireAPIErrorStarting(t, err, "ValidationException", tt.want)
				})
			}
		})
	}
}

// expressionOp is an operation with an expression that uses no placeholder, run with the names and
// the values the caller declares: values is nil for an operation that takes none.
type expressionOp struct {
	name   string
	values bool
	call   func(f dfFront, names map[string]string, values map[string]ddbtypes.AttributeValue) error
}

func expressionOps() []expressionOp {
	items := aws.String("items")
	key := map[string]ddbtypes.AttributeValue{"id": avS("001")}
	cond := aws.String("attribute_exists(a)")
	transact := func(f dfFront, item ddbtypes.TransactWriteItem) error {
		_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})

		return err
	}

	return []expressionOp{
		{"PutItem", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: cond, ExpressionAttributeNames: n, ExpressionAttributeValues: v})
			return err
		}},
		{"UpdateItem", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{
				TableName: items, Key: key, UpdateExpression: aws.String("REMOVE a"), ConditionExpression: cond,
				ExpressionAttributeNames: n, ExpressionAttributeValues: v,
			})
			return err
		}},
		{"DeleteItem", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			_, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: items, Key: key, ConditionExpression: cond, ExpressionAttributeNames: n, ExpressionAttributeValues: v})
			return err
		}},
		{"GetItem", false, func(f dfFront, n map[string]string, _ map[string]ddbtypes.AttributeValue) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ProjectionExpression: aws.String("a"), ExpressionAttributeNames: n})
			return err
		}},
		{"Query", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			values := map[string]ddbtypes.AttributeValue{":id": avS("001")}
			for k, x := range v {
				values[k] = x
			}

			_, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: items, KeyConditionExpression: aws.String("id = :id"), FilterExpression: cond,
				ExpressionAttributeNames: n, ExpressionAttributeValues: values,
			})
			return err
		}},
		{"Scan", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: items, FilterExpression: cond, ExpressionAttributeNames: n, ExpressionAttributeValues: v})
			return err
		}},
		{"BatchGetItem", false, func(f dfFront, n map[string]string, _ map[string]ddbtypes.AttributeValue) error {
			_, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{"items": {
				Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: aws.String("a"), ExpressionAttributeNames: n,
			}}})
			return err
		}},
		{"TransactGetItems", false, func(f dfFront, n map[string]string, _ map[string]ddbtypes.AttributeValue) error {
			_, err := f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{
				TableName: items, Key: key, ProjectionExpression: aws.String("a"), ExpressionAttributeNames: n,
			}}}})
			return err
		}},
		{"TransactWriteItems Put", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			return transact(f, ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{
				TableName: items, Item: key, ConditionExpression: cond, ExpressionAttributeNames: n, ExpressionAttributeValues: v,
			}})
		}},
		{"TransactWriteItems Update", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			return transact(f, ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{
				TableName: items, Key: key, UpdateExpression: aws.String("REMOVE a"), ConditionExpression: cond,
				ExpressionAttributeNames: n, ExpressionAttributeValues: v,
			}})
		}},
		{"TransactWriteItems Delete", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			return transact(f, ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{
				TableName: items, Key: key, ConditionExpression: cond, ExpressionAttributeNames: n, ExpressionAttributeValues: v,
			}})
		}},
		{"TransactWriteItems ConditionCheck", true, func(f dfFront, n map[string]string, v map[string]ddbtypes.AttributeValue) error {
			return transact(f, ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
				TableName: items, Key: key, ConditionExpression: cond, ExpressionAttributeNames: n, ExpressionAttributeValues: v,
			}})
		}},
	}
}

// A name or a value that no expression of the request uses is an error of its own, and the names
// and the values of every operation reach that check.
func TestBothFrontEndsRejectUnusedNamesAndValuesOfEveryOperationWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			for _, op := range expressionOps() {
				t.Run(op.name, func(t *testing.T) {
					f := build()
					seedItems(t, f)

					err := op.call(f, map[string]string{"#u": "u"}, nil)
					requireAPIErrorStarting(t, err, "ValidationException", "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}")

					if op.values {
						err = op.call(f, nil, map[string]ddbtypes.AttributeValue{":u": avS("u")})
						requireAPIErrorStarting(t, err, "ValidationException", "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}")
					}
				})
			}
		})
	}
}

// The size an expression may have, 4096 bytes, and the keys a placeholder map may hold: the text an
// operation answers names the expression it came from. A blank expression is an expression.
func TestBothFrontEndsLimitExpressionsAndPlaceholdersOfEveryOperationWithAbsoluteValues(t *testing.T) {
	pad := func(base string, extra int) *string { return aws.String(base + strings.Repeat(" ", extra)) }
	emptyKey := map[string]string{"": "x"}
	longKey := "#" + strings.Repeat("a", 255)

	const (
		sizeCond   = "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; expression size: 5019"
		sizeProj   = "Invalid ProjectionExpression: Expression size has exceeded the maximum allowed size;"
		sizeUpdate = "Invalid UpdateExpression: Expression size has exceeded the maximum allowed size;"
		sizeFilter = "Invalid FilterExpression: Expression size has exceeded the maximum allowed size; expression size: 5019"
		sizeBlank  = "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; expression size: 5000"
	)

	oversized := map[string]string{
		"PutItem":                           sizeCond,
		"UpdateItem":                        sizeUpdate,
		"DeleteItem":                        sizeCond,
		"GetItem":                           sizeProj,
		"Query":                             sizeFilter,
		"Scan":                              sizeFilter,
		"BatchGetItem":                      sizeProj,
		"TransactGetItems":                  sizeProj,
		"TransactWriteItems Put":            sizeCond,
		"TransactWriteItems Update":         sizeUpdate,
		"TransactWriteItems Delete":         sizeCond,
		"TransactWriteItems ConditionCheck": sizeCond,
	}

	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedItems(t, f)

			items := aws.String("items")
			key := map[string]ddbtypes.AttributeValue{"id": avS("001")}

			t.Run("an expression over 4096 bytes", func(t *testing.T) {
				for op, want := range oversized {
					t.Run(op, func(t *testing.T) {
						var err error

						switch op {
						case "PutItem":
							_, err = f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: pad("attribute_exists(a)", 5000)})
						case "UpdateItem":
							_, err = f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: items, Key: key, UpdateExpression: pad("REMOVE a", 5000)})
						case "DeleteItem":
							_, err = f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: items, Key: key, ConditionExpression: pad("attribute_exists(a)", 5000)})
						case "GetItem":
							_, err = f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ProjectionExpression: pad("a", 5000)})
						case "Query":
							_, err = f.Query(bg, &dynamodb.QueryInput{
								TableName: items, KeyConditionExpression: aws.String("id = :id"), FilterExpression: pad("attribute_exists(a)", 5000),
								ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":id": avS("001")},
							})
						case "Scan":
							_, err = f.Scan(bg, &dynamodb.ScanInput{TableName: items, FilterExpression: pad("attribute_exists(a)", 5000)})
						case "BatchGetItem":
							_, err = f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{"items": {
								Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: pad("a", 5000),
							}}})
						case "TransactGetItems":
							_, err = f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{
								TableName: items, Key: key, ProjectionExpression: pad("a", 5000),
							}}}})
						case "TransactWriteItems Put":
							_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{Put: &ddbtypes.Put{
								TableName: items, Item: key, ConditionExpression: pad("attribute_exists(a)", 5000),
							}}}})
						case "TransactWriteItems Update":
							_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{Update: &ddbtypes.Update{
								TableName: items, Key: key, UpdateExpression: pad("REMOVE a", 5000),
							}}}})
						case "TransactWriteItems Delete":
							_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{Delete: &ddbtypes.Delete{
								TableName: items, Key: key, ConditionExpression: pad("attribute_exists(a)", 5000),
							}}}})
						case "TransactWriteItems ConditionCheck":
							_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{ConditionCheck: &ddbtypes.ConditionCheck{
								TableName: items, Key: key, ConditionExpression: pad("attribute_exists(a)", 5000),
							}}}})
						}

						requireAPIErrorStarting(t, err, "ValidationException", want)
					})
				}
			})

			t.Run("4096 bytes are allowed and 4097 are not", func(t *testing.T) {
				_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: pad("attribute_not_exists(a)", 4096-23)})
				require.ErrorContains(t, err, "ConditionalCheckFailedException", "an expression of 4096 bytes is evaluated")

				_, err = f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: pad("attribute_not_exists(a)", 4097-23)})
				requireAPIErrorStarting(t, err, "ValidationException", "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; expression size: 4097")
			})

			t.Run("a blank expression is an expression", func(t *testing.T) {
				_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: pad("", 5000)})
				requireAPIErrorStarting(t, err, "ValidationException", sizeBlank)

				_, err = f.PutItem(bg, &dynamodb.PutItemInput{
					TableName: items, Item: key, ConditionExpression: aws.String(" "), ExpressionAttributeNames: map[string]string{"#a": "x"},
				})
				requireAPIErrorStarting(t, err, "ValidationException", `Invalid ConditionExpression: Syntax error; token: "<EOF>", near: " "`)
			})

			t.Run("an empty or too long placeholder key", func(t *testing.T) {
				_, err := f.PutItem(bg, &dynamodb.PutItemInput{
					TableName: items, Item: key, ConditionExpression: aws.String("attribute_exists(a)"), ExpressionAttributeNames: emptyKey,
				})
				requireAPIErrorStarting(t, err, "ValidationException", "ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key;")

				_, err = f.GetItem(bg, &dynamodb.GetItemInput{
					TableName: items, Key: key, ProjectionExpression: aws.String(longKey), ExpressionAttributeNames: map[string]string{longKey: "a"},
				})
				requireAPIErrorStarting(t, err, "ValidationException", "ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256")
			})
		})
	}
}

// The names and the values a request declares reach the expression of every operation that takes
// them: a request that is well formed answers with the item, or the item it keeps.
func TestBothFrontEndsReadAndWriteWithDeclaredNamesAndValuesWithAbsoluteValues(t *testing.T) {
	names := map[string]string{"#a": "a"}
	want := map[string]ddbtypes.AttributeValue{"a": avS("A")}

	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedItems(t, f)

			get, err := f.GetItem(bg, &dynamodb.GetItemInput{
				TableName: aws.String("items"), Key: map[string]ddbtypes.AttributeValue{"id": avS("001")},
				ProjectionExpression: aws.String("#a"), ExpressionAttributeNames: names,
			})
			require.NoError(t, err)
			require.Equal(t, want, get.Item)

			batch, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{"items": {
				Keys:                 []map[string]ddbtypes.AttributeValue{{"id": avS("001")}},
				ProjectionExpression: aws.String("#a"), ExpressionAttributeNames: names,
			}}})
			require.NoError(t, err)
			require.Equal(t, []map[string]ddbtypes.AttributeValue{want}, batch.Responses["items"])

			txn, err := f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{
				TableName: aws.String("items"), Key: map[string]ddbtypes.AttributeValue{"id": avS("001")},
				ProjectionExpression: aws.String("#a"), ExpressionAttributeNames: names,
			}}}})
			require.NoError(t, err)
			require.Len(t, txn.Responses, 1)
			require.Equal(t, want, txn.Responses[0].Item)

			query, err := f.Query(bg, &dynamodb.QueryInput{
				TableName: aws.String("items"), KeyConditionExpression: aws.String("id = :id"), FilterExpression: aws.String("#a = :a"),
				ProjectionExpression: aws.String("#a"), ExpressionAttributeNames: names,
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":id": avS("001"), ":a": avS("A")},
			})
			require.NoError(t, err)
			require.Equal(t, []map[string]ddbtypes.AttributeValue{want}, query.Items)

			scan, err := f.Scan(bg, &dynamodb.ScanInput{
				TableName: aws.String("items"), FilterExpression: aws.String("#a = :a"),
				ProjectionExpression: aws.String("#a"), ExpressionAttributeNames: names,
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":a": avS("A")},
			})
			require.NoError(t, err)
			require.Equal(t, []map[string]ddbtypes.AttributeValue{want}, scan.Items)

			// A condition on a name that fails is the conditional check failure of that operation.
			failing := aws.String("#a = :other")
			other := map[string]ddbtypes.AttributeValue{":other": avS("B")}

			_, err = f.PutItem(bg, &dynamodb.PutItemInput{
				TableName: aws.String("items"), Item: map[string]ddbtypes.AttributeValue{"id": avS("001")},
				ConditionExpression: failing, ExpressionAttributeNames: names, ExpressionAttributeValues: other,
			})
			require.ErrorContains(t, err, "ConditionalCheckFailedException")

			_, err = f.DeleteItem(bg, &dynamodb.DeleteItemInput{
				TableName: aws.String("items"), Key: map[string]ddbtypes.AttributeValue{"id": avS("001")},
				ConditionExpression: failing, ExpressionAttributeNames: names, ExpressionAttributeValues: other,
			})
			require.ErrorContains(t, err, "ConditionalCheckFailedException")

			updated, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{
				TableName: aws.String("items"), Key: map[string]ddbtypes.AttributeValue{"id": avS("001")},
				UpdateExpression:          aws.String("SET #a = :v"),
				ConditionExpression:       aws.String("#a = :a"),
				ExpressionAttributeNames:  names,
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("Z"), ":a": avS("A")},
				ReturnValues:              ddbtypes.ReturnValueUpdatedNew,
			})
			require.NoError(t, err)
			require.Equal(t, map[string]ddbtypes.AttributeValue{"a": avS("Z")}, updated.Attributes)

			// Each kind of item of a TransactWriteItems reads the names and values it declares, on
			// items of this step's own.
			table := aws.String("items")
			keyOf := func(id string) map[string]ddbtypes.AttributeValue {
				return map[string]ddbtypes.AttributeValue{"id": avS(id)}
			}
			isA := map[string]ddbtypes.AttributeValue{":a": avS("A")}

			for _, id := range []string{"tx-update", "tx-delete", "tx-check"} {
				_, err = f.PutItem(bg, &dynamodb.PutItemInput{TableName: table, Item: map[string]ddbtypes.AttributeValue{"id": avS(id), "a": avS("A")}})
				require.NoError(t, err)
			}

			_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{Put: &ddbtypes.Put{
					TableName: table, Item: map[string]ddbtypes.AttributeValue{"id": avS("tx-put"), "a": avS("A")},
					ConditionExpression: aws.String("attribute_not_exists(#a)"), ExpressionAttributeNames: names,
				}},
				{Update: &ddbtypes.Update{
					TableName: table, Key: keyOf("tx-update"), UpdateExpression: aws.String("SET #a = :v"), ConditionExpression: aws.String("#a = :a"),
					ExpressionAttributeNames: names, ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("Z"), ":a": avS("A")},
				}},
				{Delete: &ddbtypes.Delete{
					TableName: table, Key: keyOf("tx-delete"), ConditionExpression: aws.String("#a = :a"),
					ExpressionAttributeNames: names, ExpressionAttributeValues: isA,
				}},
				{ConditionCheck: &ddbtypes.ConditionCheck{
					TableName: table, Key: keyOf("tx-check"), ConditionExpression: aws.String("#a = :a"),
					ExpressionAttributeNames: names, ExpressionAttributeValues: isA,
				}},
			}})
			require.NoError(t, err)

			for id, wantItem := range map[string]map[string]ddbtypes.AttributeValue{
				"tx-put":    {"id": avS("tx-put"), "a": avS("A")},
				"tx-update": {"id": avS("tx-update"), "a": avS("Z")},
			} {
				got, getErr := f.GetItem(bg, &dynamodb.GetItemInput{TableName: table, Key: keyOf(id)})
				require.NoError(t, getErr)
				require.Equal(t, wantItem, got.Item, id)
			}

			// The aws-v2 client answers a missing item with an empty map and the server with none.
			deleted, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: table, Key: keyOf("tx-delete")})
			require.NoError(t, err)
			require.Empty(t, deleted.Item)

			_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{ConditionCheck: &ddbtypes.ConditionCheck{
					TableName: table, Key: keyOf("tx-check"), ConditionExpression: failing,
					ExpressionAttributeNames: names, ExpressionAttributeValues: other,
				}},
			}})
			require.ErrorContains(t, err, "TransactionCanceledException")
			require.ErrorContains(t, err, "ConditionalCheckFailed")
		})
	}
}
