package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The ClientRequestToken of #345 with the table ARNs of #348. DynamoDB Local binds a token to the
// table reference as the request wrote it: the name and the ARN of one table are other parameters.
// minidyn does the same. Local does not take an ARN in a transaction (the divergence of
// TestE2E_TableARNInTransactions), so a call that names the table by its ARN is a missing table on
// Local and the token is not kept; minidyn takes the ARN and keeps the token.

// tokenARNScenario creates the table orders, calls TransactWriteItems with ReturnConsumedCapacity
// TOTAL naming it by first and then by second, under one token, and reports both answers.
func tokenARNScenario(t *testing.T, client *dynamodb.Client, first, second string) string {
	t.Helper()

	ctx := context.Background()
	arnOrdersWithAnItem(ctx, t, client)

	token := uniqueToken("e2e-arn")

	call := func(ref string) string {
		out, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			ClientRequestToken: aws.String(token), ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityTotal,
			TransactItems: []dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{TableName: aws.String(ref), Item: arnItem("b", "1")}}},
		}, skipClientValidation)
		if err != nil {
			return arnAnswer(err)
		}

		var names []string
		for _, cc := range out.ConsumedCapacity {
			names = append(names, aws.ToString(cc.TableName))
		}

		return "OK " + strings.Join(names, ",")
	}

	return call(first) + " | " + call(second)
}

// The name and then the ARN of one table under one token are other parameters on both engines.
func TestE2E_TransactWriteClientRequestTokenNameThenTableARN(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		return tokenARNScenario(t, client, "orders", arnOfOrders)
	})
}

// The ARN and then the name, and the ARN twice. Local answers a missing table to the ARN, so it
// keeps no token; minidyn takes the ARN, remembers the token and answers the repeat by the plain
// name of the table. The test asserts each engine.
func TestE2E_TransactWriteClientRequestTokenTableARNDivergence(t *testing.T) {
	const missing = "ResourceNotFoundException: Cannot do operations on a non-existent table"

	arnThenName := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		return tokenARNScenario(t, client, arnOfOrders, "orders")
	}

	arnTwice := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		return tokenARNScenario(t, client, arnOfOrders, arnOfOrders)
	}

	defOnEach(t, nil, arnThenName, equals("OK orders | IdempotentParameterMismatchException:"), equals(missing+" | OK orders"))
	defOnEach(t, nil, arnTwice, equals("OK orders | OK orders"), equals(missing+" | "+missing))
}
