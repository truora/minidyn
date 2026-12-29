package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The ClientRequestToken of #345 with the table ARNs of #348. Real DynamoDB takes the name and the
// ARN of one table as the same parameter, and minidyn follows it (#470). DynamoDB Local binds a token
// to the table reference as the request wrote it, and takes no ARN in a transaction (the divergence
// of TestE2E_TableARNInTransactions), so a call that names the table by its ARN is a missing table
// there and the token is not kept. The tests assert each engine.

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

// The name and then the ARN of one table under one token replay on minidyn and are other parameters
// on Local.
func TestE2E_TransactWriteClientRequestTokenNameThenTableARN(t *testing.T) {
	nameThenARN := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		return tokenARNScenario(t, client, "orders", arnOfOrders)
	}

	defOnEach(t, nil, nameThenARN, equals("OK orders | OK orders"), equals("OK orders | IdempotentParameterMismatchException:"))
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

	defOnEach(t, nil, arnThenName, equals("OK orders | OK orders"), equals(missing+" | OK orders"))
	defOnEach(t, nil, arnTwice, equals("OK orders | OK orders"), equals(missing+" | "+missing))
}
