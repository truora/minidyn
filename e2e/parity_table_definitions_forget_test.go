package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// After an UpdateTable that changes an index, DynamoDB Local keeps the attribute definitions of
// the key of the table and of the indexes that remain, plus the ones that request declared, and
// forgets the others (#212). A later request can then define a forgotten attribute again with
// another type, and can not rely on it.

type defStep struct {
	attrs defAttrs
	ups   []dynamodbtypes.GlobalSecondaryIndexUpdate
}

// defWaitSettled waits until the table and all its indexes are active, and every deleted index is
// gone from the description: DynamoDB Local changes the definitions of the table at that moment.
func defWaitSettled(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	deadline := time.Now().Add(90 * time.Second)

	for time.Now().Before(deadline) {
		out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(parityPokemonTable)})
		if err == nil && out.Table.TableStatus == dynamodbtypes.TableStatusActive {
			settled := true

			for _, g := range out.Table.GlobalSecondaryIndexes {
				settled = settled && g.IndexStatus == dynamodbtypes.IndexStatusActive
			}

			if settled {
				return
			}
		}

		time.Sleep(300 * time.Millisecond)
	}

	t.Fatalf("timeout waiting for the indexes of %q to settle", parityPokemonTable)
}

// defRunSteps creates a table with only "id" and sends each step, waiting for the indexes to
// settle between them. It returns the outcome of each step and the state the table was left in.
func defRunSteps(ctx context.Context, t *testing.T, client *dynamodb.Client, steps []defStep) []string {
	t.Helper()

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String(parityPokemonTable),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		KeySchema:            defKeys2(defHash("id")),
		AttributeDefinitions: unusedAttrs3("id"),
	})
	require.NoError(t, err)

	results := []string{}

	for _, step := range steps {
		outcome := "OK"
		if _, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
			TableName: aws.String(parityPokemonTable), AttributeDefinitions: step.attrs, GlobalSecondaryIndexUpdates: step.ups,
		}, skipClientValidation); err != nil {
			outcome = normalizeSDKErrorString(err.Error())
		}

		defWaitSettled(ctx, t, client)

		results = append(results, outcome+" | "+defDescribeState(ctx, t, client))
	}

	return results
}

func TestE2E_UpdateTableForgetsAttributesNoKeyUses(t *testing.T) {
	type updates = []dynamodbtypes.GlobalSecondaryIndexUpdate

	typed := func(name string, typ dynamodbtypes.ScalarAttributeType) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: typ}
	}
	s, n := dynamodbtypes.ScalarAttributeTypeS, dynamodbtypes.ScalarAttributeTypeN
	createG1 := defStep{attrs: unusedAttrs3("q"), ups: updates{defCreateIndex("idx_g1", defHash("q"))}}

	tests := []struct {
		name  string
		steps []defStep
	}{
		// the definitions the delete resends stay, so the type of q can't change
		{"DeleteResendingTheDefinition", []defStep{
			createG1,
			{attrs: unusedAttrs3("id", "q"), ups: updates{defDeleteIndex("idx_g1")}},
			{attrs: defAttrs{typed("q", n)}, ups: updates{defCreateIndex("idx_g2", defHash("q"))}},
		}},
		// the delete declares nothing: q is forgotten, and may come back with another type
		{"DeleteWithNoDefinitions", []defStep{
			createG1,
			{ups: updates{defDeleteIndex("idx_g1")}},
			{attrs: defAttrs{typed("q", n)}, ups: updates{defCreateIndex("idx_g2", defHash("q"))}},
		}},
		// a forgotten attribute is not defined for a later index, whatever else the request defines
		{"DeletedIndexAttributeNeedsItsDefinition", []defStep{
			createG1,
			{ups: updates{defDeleteIndex("idx_g1")}},
			{attrs: unusedAttrs3("x"), ups: updates{defCreateIndex("idx_g2", defHash("q"))}},
			{attrs: unusedAttrs3("id"), ups: updates{defCreateIndex("idx_g3", defHash("q"))}},
			{attrs: defAttrs{typed("q", s)}, ups: updates{defCreateIndex("idx_g4", defHash("q"))}},
		}},
		// the old type is still known while the request is validated: a delete can't retype q,
		// with or without the other definitions, and the rejection keeps the index
		{"DeleteRetypingTheAttribute", []defStep{
			createG1,
			{attrs: defAttrs{typed("id", s), typed("q", n)}, ups: updates{defDeleteIndex("idx_g1")}},
		}},
		{"DeleteRetypingOnlyTheAttribute", []defStep{
			createG1,
			{attrs: defAttrs{typed("q", n)}, ups: updates{defDeleteIndex("idx_g1")}},
		}},
		// an attribute a request declared and no key used is forgotten by the next index change
		{"SupersededDeclaredAttribute", []defStep{
			{attrs: unusedAttrs3("q", "extra"), ups: updates{defCreateIndex("idx_g1", defHash("q"))}},
			{attrs: unusedAttrs3("q2"), ups: updates{defCreateIndex("idx_g2", defHash("q2"))}},
			{attrs: unusedAttrs3("q2"), ups: updates{defCreateIndex("idx_g3", defHash("extra"))}},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defRunSteps(context.Background(), t, client, tt.steps)
			})
		})
	}
}

// A request may define a new attribute twice with different types, which the table has not
// defined before: the last entry wins, whichever order the types come in.
func TestE2E_UpdateTableRepeatedNewAttributeLastEntryWins(t *testing.T) {
	typed := func(name string, typ dynamodbtypes.ScalarAttributeType) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: typ}
	}
	s, n := dynamodbtypes.ScalarAttributeTypeS, dynamodbtypes.ScalarAttributeTypeN

	tests := []struct {
		name  string
		attrs defAttrs
	}{
		{"StringThenNumber", defAttrs{typed("q", s), typed("q", n)}},
		{"NumberThenString", defAttrs{typed("q", n), typed("q", s)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()

				return defRunSteps(context.Background(), t, client, []defStep{
					{attrs: tt.attrs, ups: []dynamodbtypes.GlobalSecondaryIndexUpdate{defCreateIndex("idx_g1", defHash("q"))}},
				})
			})
		})
	}
}
