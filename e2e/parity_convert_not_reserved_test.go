package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// CONVERT is on the AWS list of reserved words, but real DynamoDB (record ItemConvertReserved,
// 2026-12-10, #467) and DynamoDB Local take it as an attribute name, in any case and in every
// kind of expression. COMMENT is rejected as reserved. Both engines must answer alike.
func TestE2E_ConvertIsNotReservedButCommentIs(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()
		ctx := context.Background()

		fuzzSetup(ctx, t, client, fuzzKey("a", "1"))

		table := aws.String(fuzzTable)
		key := fuzzKey("a", "1")
		v := map[string]dynamodbtypes.AttributeValue{":v": fzS("x")}
		pv := map[string]dynamodbtypes.AttributeValue{":p": fzS("a"), ":v": fzS("x")}

		var out []string

		for _, w := range []string{"CONVERT", "convert", "Convert", "COMMENT", "comment"} {
			for _, path := range []string{w, "a." + w} {
				_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: aws.String(path)})
				out = append(out, "projection "+path+": "+fuzzErrString(err))

				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
					TableName: table, Item: fuzzKey("a", "1"), ConditionExpression: aws.String(path + " = :v"), ExpressionAttributeValues: v,
				})
				out = append(out, "condition "+path+": "+fuzzErrString(err))

				_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: aws.String(path + " = :v"), ExpressionAttributeValues: v})
				out = append(out, "scan filter "+path+": "+fuzzErrString(err))

				_, err = client.Query(ctx, &dynamodb.QueryInput{
					TableName: table, KeyConditionExpression: aws.String("pk = :p"),
					FilterExpression: aws.String(path + " = :v"), ExpressionAttributeValues: pv,
				})
				out = append(out, "query filter "+path+": "+fuzzErrString(err))

				_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: table, Key: key, UpdateExpression: aws.String("SET " + path + " = :v"), ExpressionAttributeValues: v,
				})
				out = append(out, "set "+path+": "+fuzzErrString(err))
			}

			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String("REMOVE " + w)})
			out = append(out, "remove "+w+": "+fuzzErrString(err))

			_, err = client.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p AND " + w + " = :v"), ExpressionAttributeValues: pv,
			})
			out = append(out, "key condition "+w+": "+fuzzErrString(err))
		}

		return out
	})
}
