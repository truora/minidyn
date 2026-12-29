package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The orders of #243: what the front ends used to check ahead of core (the unused names and
// values, ReturnValuesOnConditionCheckFailure, ReturnValues, ReturnConsumedCapacity, the bad
// placeholder keys) is checked where DynamoDB checks it, one request with two problems at a
// time. Every case sends two problems and asserts the one DynamoDB Local reports first, except
// where one is an invalid enum of the request, which minidyn reports first, as real DynamoDB does
// (#463).
func TestE2E_ValidationOrderCore(t *testing.T) { //nolint:gocognit // one table of independent parity cases
	ahead := map[string]enumAhead{
		"PutBadReturnValuesRVOCCF":                      {enumTwo(enumReturnValuesConstraint, enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Return values set to invalid value"},
		"DeleteBadReturnValuesRVOCCF":                   {enumTwo(enumReturnValuesConstraint, enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Return values set to invalid value"},
		"UpdateBadNumberInvalidRVOCCF":                  {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :v"},
		"PutMissingKeyInvalidRVOCCF":                    {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: One of the required keys was not given a value"},
		"PutOversizedKeyInvalidRVOCCF":                  {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Hash primary key values must be under 2048 bytes, and range primary key values must be under 1024 bytes"},
		"PutUnusedValueMissingTableInvalidReturnValues": {enumBare("Return values set to invalid value"), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"PutBadCapacityMissingTable":                    {enumOne(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"UpdateBadCapacityMissingTable":                 {enumBare(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"DeleteBadCapacityMissingTable":                 {enumOne(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"GetBadCapacityMissingTable":                    {enumOne(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"PutBadCapacityMissingKey":                      {enumOne(enumCapacity("BOGUS")), "api error ValidationException: One of the required keys was not given a value"},
		"UpdateBadCapacityMissingKey":                   {enumBare(enumCapacity("BOGUS")), "api error ValidationException: The number of conditions on the keys is invalid"},
		"DeleteBadCapacityMissingKey":                   {enumOne(enumCapacity("BOGUS")), "api error ValidationException: The number of conditions on the keys is invalid"},
		"GetBadCapacityMissingKey":                      {enumOne(enumCapacity("BOGUS")), "api error ValidationException: The number of conditions on the keys is invalid"},
		"PutBadCapacityUnusedValue":                     {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"},
		"UpdateBadCapacityUnusedValue":                  {enumBare(enumCapacity("BOGUS")), "api error ValidationException: Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"},
		"DeleteBadCapacityUnusedValue":                  {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"},
		"PutRVOCCFMissingTable":                         {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"UpdateRVOCCFMissingTable":                      {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"DeleteRVOCCFMissingTable":                      {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"UpdateRVOCCFUnusedValue":                       {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"},
		"UpdateRVOCCFUnusedName":                        {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"},
		"UpdateRVOCCFUndefinedValue":                    {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :x"},
		"UpdateRVOCCFSyntaxError":                       {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"SET\""},
		"UpdateRVOCCFMissingKey":                        {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: The number of conditions on the keys is invalid"},
		"PutBadCapacityRVOCCF":                          {enumTwo(enumCapacity("BOGUS"), enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure"))},
		"PutBadCapacityBadReturnValues":                 {enumTwo(enumCapacity("BOGUS"), enumReturnValuesConstraint), "api error ValidationException: Return values set to invalid value"},
		"PutBadCapacitySyntaxError":                     {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"= \""},
		"PutBadCapacityUndefinedValue":                  {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Invalid ConditionExpression: An expression attribute value used in expression is not defined; attribute value: :x"},
		"PutBadReturnValuesMissingTable":                {enumBare("Return values set to invalid value"), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"UpdateBadCapacityRVOCCF":                       {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure"))},
		"UpdateBadCapacitySyntaxError":                  {enumBare(enumCapacity("BOGUS")), "api error ValidationException: Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"SET\""},
		"UpdateBadCapacityUndefinedValue":               {enumBare(enumCapacity("BOGUS")), "api error ValidationException: Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :x"},
		"DeleteBadCapacityRVOCCF":                       {enumTwo(enumCapacity("BOGUS"), enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure"))},
		"DeleteBadCapacityBadReturnValues":              {enumTwo(enumCapacity("BOGUS"), enumReturnValuesConstraint), "api error ValidationException: Return values set to invalid value"},
		"DeleteBadCapacitySyntaxError":                  {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"= \""},
		"DeleteBadReturnValuesMissingTable":             {enumBare("Return values set to invalid value"), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"GetBadCapacityUnusedName":                      {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"},
		"GetBadCapacitySyntaxError":                     {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Invalid ProjectionExpression: Syntax error; token: \"<EOF>\", near: \",\""},
		"QueryBadCapacityMissingTable":                  {enumOne(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"ScanBadCapacityMissingTable":                   {enumOne(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"QueryBadCapacityUnusedValue":                   {enumOne(enumCapacity("BOGUS")), "api error ValidationException: Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"},
		"BatchGetBadCapacityMissingTable":               {enumOne(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"TransactGetBadCapacityMissingTable":            {enumOne(enumCapacity("BOGUS")), "ResourceNotFoundException: Cannot do operations on a non-existent table"},
		"PutValuesWithoutExpressionRVOCCF":              {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeValues can only be specified when using expressions"},
		"DeleteValuesWithoutExpressionRVOCCF":           {enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), "api error ValidationException: ExpressionAttributeValues can only be specified when using expressions"},
	}

	tbl := aws.String(emptyKeyTable)
	missing := aws.String("no-such-table")
	okKey := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	noSK := ekItem{"pk": ekS("a")}
	rvoccf := dynamodbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")
	badCapacity := dynamodbtypes.ReturnConsumedCapacity("BOGUS")
	badRV := dynamodbtypes.ReturnValue("BOGUS")
	badNumber := &dynamodbtypes.AttributeValueMemberN{Value: "abc"}
	bigList := &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{ksS(isLimit + 1)}}

	type fn = func(ctx context.Context, c *dynamodb.Client) string

	put := func(table *string, item ekItem, cond string, names map[string]string, vals ekItem, mod func(*dynamodb.PutItemInput)) fn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.PutItemInput{TableName: table, Item: item, ExpressionAttributeNames: names, ExpressionAttributeValues: vals}
			if cond != "" {
				in.ConditionExpression = aws.String(cond)
			}

			if mod != nil {
				mod(in)
			}

			_, err := c.PutItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	update := func(table *string, key ekItem, expr string, names map[string]string, vals ekItem, mod func(*dynamodb.UpdateItemInput)) fn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.UpdateItemInput{TableName: table, Key: key, ExpressionAttributeNames: names, ExpressionAttributeValues: vals}
			if expr != "" {
				in.UpdateExpression = aws.String(expr)
			}

			if mod != nil {
				mod(in)
			}

			_, err := c.UpdateItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	del := func(table *string, key ekItem, cond string, names map[string]string, vals ekItem, mod func(*dynamodb.DeleteItemInput)) fn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.DeleteItemInput{TableName: table, Key: key, ExpressionAttributeNames: names, ExpressionAttributeValues: vals}
			if cond != "" {
				in.ConditionExpression = aws.String(cond)
			}

			if mod != nil {
				mod(in)
			}

			_, err := c.DeleteItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	get := func(table *string, key ekItem, proj string, names map[string]string, mod func(*dynamodb.GetItemInput)) fn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.GetItemInput{TableName: table, Key: key, ExpressionAttributeNames: names}
			if proj != "" {
				in.ProjectionExpression = aws.String(proj)
			}

			if mod != nil {
				mod(in)
			}

			_, err := c.GetItem(ctx, in)

			return fuzzErrString(err)
		}
	}
	query := func(vals ekItem, mod func(*dynamodb.QueryInput)) fn {
		return func(ctx context.Context, c *dynamodb.Client) string {
			in := &dynamodb.QueryInput{TableName: tbl, KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: vals}
			if mod != nil {
				mod(in)
			}

			_, err := c.Query(ctx, in)

			return fuzzErrString(err)
		}
	}

	item := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	itemNoSK := ekItem{"pk": ekS("a")}
	vx := ekItem{":v": ekS("x")}
	unusedV := ekItem{":v": ekS("x"), ":u": ekS("y")}
	unusedName := map[string]string{"#u": "u"}
	// 33 names of 65535 bytes are over 2 MiB.
	bigNames := map[string]string{}
	for i := 0; i < 33; i++ {
		bigNames[fmt.Sprintf("#n%02d", i)] = strings.Repeat("a", 65535)
	}

	putRVOCCF := func(in *dynamodb.PutItemInput) { in.ReturnValuesOnConditionCheckFailure = rvoccf }
	updRVOCCF := func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = rvoccf }
	delRVOCCF := func(in *dynamodb.DeleteItemInput) { in.ReturnValuesOnConditionCheckFailure = rvoccf }
	putCap := func(in *dynamodb.PutItemInput) { in.ReturnConsumedCapacity = badCapacity }
	updCap := func(in *dynamodb.UpdateItemInput) { in.ReturnConsumedCapacity = badCapacity }
	delCap := func(in *dynamodb.DeleteItemInput) { in.ReturnConsumedCapacity = badCapacity }
	getCap := func(in *dynamodb.GetItemInput) { in.ReturnConsumedCapacity = badCapacity }
	putRV := func(in *dynamodb.PutItemInput) { in.ReturnValues = dynamodbtypes.ReturnValueAllNew }
	delRV := func(in *dynamodb.DeleteItemInput) { in.ReturnValues = dynamodbtypes.ReturnValueAllNew }
	updRV := func(in *dynamodb.UpdateItemInput) { in.ReturnValues = badRV }

	tests := []struct {
		name string
		fn   fn
	}{
		// the comments of #243, in order
		{"UpdateUnusedBadNumberWithExpression", update(tbl, okKey, "SET n = :w", nil, ekItem{":w": ekS("x"), ":v": badNumber}, nil)},
		{"UpdateValuesWithoutExpression", update(tbl, okKey, "", nil, ekItem{":v": badNumber}, nil)},
		{"UpdateNamesWithoutExpressionEmptyName", update(tbl, okKey, "", map[string]string{"#a": ""}, nil, nil)},
		{"UpdateBadNumberInvalidRVOCCF", update(tbl, okKey, "SET n = :v", nil, ekItem{":v": badNumber}, updRVOCCF)},
		{"PutMissingTableUnusedValue", put(missing, item, "attribute_not_exists(pk)", nil, ekItem{":u": ekS("y")}, nil)},
		{"PutMissingTableUnusedName", put(missing, item, "attribute_not_exists(pk)", unusedName, nil, nil)},
		{"PutMissingKeyUndefinedValue", put(tbl, itemNoSK, "n = :x", nil, nil, nil)},
		{"PutMissingKeyUndeclaredName", put(tbl, itemNoSK, "attribute_not_exists(#n)", nil, nil, nil)},
		{"PutMissingKeyInvalidRVOCCF", put(tbl, itemNoSK, "", nil, nil, putRVOCCF)},
		{"PutOversizedKeyInvalidRVOCCF", put(tbl, ekItem{"pk": ksS(2049), "sk": ekS("1")}, "", nil, nil, putRVOCCF)},
		{"PutMissingKeyUnusedValue", put(tbl, itemNoSK, "attribute_not_exists(pk)", nil, ekItem{":u": ekS("y")}, nil)},
		{"QueryBadNumberUnusedValue", query(ekItem{":p": ekS("a"), ":n": badNumber, ":u": ekS("y")}, nil)},
		{"QueryBadNumberFilterSyntaxError", query(ekItem{":p": ekS("a"), ":n": badNumber}, func(in *dynamodb.QueryInput) { in.FilterExpression = aws.String("n = :n AND") })},
		{"UpdateSyntaxErrorUnusedValue", update(tbl, okKey, "SET", nil, ekItem{":v": ekS("x")}, nil)},
		{"PutOversizedValueSyntaxError", put(tbl, item, "x = :b AND", nil, ekItem{":b": bigList}, nil)},
		{"PutOversizedValueUnusedValue", put(tbl, item, "x = :a", nil, ekItem{":a": ekS("x"), ":b": bigList}, nil)},
		{"UpdateOversizedValueSyntaxError", update(tbl, okKey, "SET n = :b ,", nil, ekItem{":b": bigList}, nil)},
		{"UpdateOversizedValueUnusedValue", update(tbl, okKey, "SET n = :a", nil, ekItem{":a": ekS("x"), ":b": bigList}, nil)},
		{"PutSyntaxErrorUnusedName", put(tbl, item, "n = ", unusedName, nil, nil)},
		{"PutSyntaxErrorUnusedValue", put(tbl, item, "n = ", nil, ekItem{":u": ekS("y")}, nil)},
		{"PutStaticErrorUnusedValue", put(tbl, item, "foo(n)", nil, ekItem{":u": ekS("y")}, nil)},
		{"PutReservedWordUnusedName", put(tbl, item, "name = :v", unusedName, vx, nil)},
		{"DeleteSyntaxErrorUnusedName", del(tbl, okKey, "n = ", unusedName, nil, nil)},
		{"DeleteSyntaxErrorUnusedValue", del(tbl, okKey, "n = ", nil, ekItem{":u": ekS("y")}, nil)},
		{"DeleteStaticErrorUnusedName", del(tbl, okKey, "foo(n)", unusedName, nil, nil)},
		{"UpdateStaticErrorUnusedValue", update(tbl, okKey, "SET a = foo(b)", nil, ekItem{":u": ekS("y")}, nil)},
		{"GetSyntaxErrorUnusedName", get(tbl, okKey, "a,", unusedName, nil)},
		{"GetReservedWordUnusedName", get(tbl, okKey, "name", unusedName, nil)},
		{"PutBadPlaceholderNameKeyMissingTable", put(missing, item, "attribute_not_exists(#)", map[string]string{"#": "a"}, nil, nil)},
		{"PutBadPlaceholderNameSyntaxMissingTable", put(missing, item, "attribute_not_exists(#a)", map[string]string{"a": "a"}, nil, nil)},
		{"PutBadPlaceholderValueKeyMissingTable", put(missing, item, "n = :", nil, ekItem{":": ekS("x")}, nil)},
		{"PutBadPlaceholderValueSyntaxMissingTable", put(missing, item, "n = :a", nil, ekItem{"a": ekS("x")}, nil)},
		{"UpdateBadPlaceholderNameKeyMissingTable", update(missing, okKey, "SET #a = :v", map[string]string{"#": "a"}, vx, nil)},
		{"UpdateBadPlaceholderValueKeyMissingTable", update(missing, okKey, "SET n = :v", nil, ekItem{":": ekS("x"), ":v": ekS("x")}, nil)},
		{"DeleteBadPlaceholderNameKeyMissingTable", del(missing, okKey, "attribute_exists(#a)", map[string]string{"#": "a"}, nil, nil)},
		{"DeleteBadPlaceholderValueKeyMissingTable", del(missing, okKey, "n = :", nil, ekItem{":": ekS("x")}, nil)},
		{"GetBadPlaceholderNameKeyMissingTable", get(missing, okKey, "#a", map[string]string{"#": "a"}, nil)},
		{"PutOverBigNamesUnusedName", put(tbl, item, "attribute_not_exists(pk)", bigNames, nil, nil)},
		{"PutOverBigValuesUnusedValue", put(tbl, item, "n = :a", nil, ekItem{":a": ekS("x"), ":b": ksS(2<<20 + 1)}, nil)},
		{"UpdateOverBigNamesUnusedName", update(tbl, okKey, "SET n = :v", bigNames, vx, nil)},
		{"DeleteOverBigNamesUnusedName", del(tbl, okKey, "attribute_exists(pk)", bigNames, nil, nil)},
		{"PutUnusedValueMissingTableInvalidReturnValues", put(missing, item, "attribute_not_exists(pk)", nil, ekItem{":u": ekS("y")}, putRV)},
		{"PutUnusedValueInvalidReturnValues", put(tbl, item, "attribute_not_exists(pk)", nil, ekItem{":u": ekS("y")}, putRV)},
		{"PutUnusedNameInvalidReturnValues", put(tbl, item, "attribute_not_exists(pk)", unusedName, nil, putRV)},
		{"DeleteUnusedValueMissingTable", del(missing, okKey, "attribute_exists(pk)", nil, ekItem{":u": ekS("y")}, nil)},
		{"DeleteUnusedNameMissingTable", del(missing, okKey, "attribute_exists(pk)", unusedName, nil, nil)},
		{"DeleteUnusedValueInvalidReturnValues", del(tbl, okKey, "attribute_exists(pk)", nil, ekItem{":u": ekS("y")}, delRV)},
		{"DeleteUnusedNameInvalidReturnValues", del(tbl, okKey, "attribute_exists(pk)", unusedName, nil, delRV)},
		{"UpdateUnusedNameOverlap", update(tbl, okKey, "SET a = :v, a = :v", unusedName, vx, nil)},
		{"UpdateUnusedValueOverlap", update(tbl, okKey, "SET a = :v, a = :v", nil, unusedV, nil)},
		{"UpdateUnusedValueParentheses", update(tbl, okKey, "SET a = ((:v))", nil, unusedV, nil)},
		{"UpdateUnusedNameParentheses", update(tbl, okKey, "SET a = ((:v))", unusedName, vx, nil)},
		{"UpdateUnusedValueOperandError", update(tbl, okKey, "SET a = :v + :v", nil, unusedV, nil)},
		{"UpdateUnusedNameOperandError", update(tbl, okKey, "SET a = :v + :v", unusedName, vx, nil)},
		{"UpdateUnusedValueTwoClauses", update(tbl, okKey, "SET a = :v SET b = :v", nil, unusedV, nil)},
		{"UpdateUnusedNameTwoClauses", update(tbl, okKey, "SET a = :v SET b = :v", unusedName, vx, nil)},
		{"UpdateUnusedValueConditionSyntax", update(tbl, okKey, "SET a = :v", nil, unusedV, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("n = ") })},
		// ReturnConsumedCapacity, ReturnValues and RVOCCF against an unknown table and each other
		{"PutBadCapacityMissingTable", put(missing, item, "", nil, nil, putCap)},
		{"UpdateBadCapacityMissingTable", update(missing, okKey, "SET n = :v", nil, vx, updCap)},
		{"DeleteBadCapacityMissingTable", del(missing, okKey, "", nil, nil, delCap)},
		{"GetBadCapacityMissingTable", get(missing, okKey, "", nil, getCap)},
		{"PutBadCapacityMissingKey", put(tbl, itemNoSK, "", nil, nil, putCap)},
		{"UpdateBadCapacityMissingKey", update(tbl, noSK, "SET n = :v", nil, vx, updCap)},
		{"DeleteBadCapacityMissingKey", del(tbl, noSK, "", nil, nil, delCap)},
		{"GetBadCapacityMissingKey", get(tbl, noSK, "", nil, getCap)},
		{"PutBadCapacityUnusedValue", put(tbl, item, "attribute_not_exists(pk)", nil, ekItem{":u": ekS("y")}, putCap)},
		{"UpdateBadCapacityUnusedValue", update(tbl, okKey, "SET n = :v", nil, unusedV, updCap)},
		{"DeleteBadCapacityUnusedValue", del(tbl, okKey, "attribute_exists(pk)", nil, ekItem{":u": ekS("y")}, delCap)},
		{"UpdateBadCapacityBadReturnValues", update(tbl, okKey, "SET n = :v", nil, vx, func(in *dynamodb.UpdateItemInput) { updCap(in); updRV(in) })},
		{"PutRVOCCFMissingTable", put(missing, item, "", nil, nil, putRVOCCF)},
		{"UpdateRVOCCFMissingTable", update(missing, okKey, "SET n = :v", nil, vx, updRVOCCF)},
		{"DeleteRVOCCFMissingTable", del(missing, okKey, "", nil, nil, delRVOCCF)},
		{"PutRVOCCFUnusedValue", put(tbl, item, "attribute_not_exists(pk)", nil, ekItem{":u": ekS("y")}, putRVOCCF)},
		{"UpdateRVOCCFUnusedValue", update(tbl, okKey, "SET n = :v", nil, unusedV, updRVOCCF)},
		{"UpdateRVOCCFUnusedName", update(tbl, okKey, "SET n = :v", unusedName, vx, updRVOCCF)},
		{"DeleteRVOCCFUnusedValue", del(tbl, okKey, "attribute_exists(pk)", nil, ekItem{":u": ekS("y")}, delRVOCCF)},
		{"DeleteRVOCCFUnusedName", del(tbl, okKey, "attribute_exists(pk)", unusedName, nil, delRVOCCF)},
		{"UpdateRVOCCFUndefinedValue", update(tbl, okKey, "SET n = :x", nil, nil, updRVOCCF)},
		{"DeleteRVOCCFUndefinedValue", del(tbl, okKey, "n = :x", nil, nil, delRVOCCF)},
		{"PutRVOCCFUndefinedValue", put(tbl, item, "n = :x", nil, nil, putRVOCCF)},
		{"DeleteRVOCCFSyntaxError", del(tbl, okKey, "n = ", nil, nil, delRVOCCF)},
		{"UpdateRVOCCFSyntaxError", update(tbl, okKey, "SET", nil, nil, updRVOCCF)},
		{"PutRVOCCFSyntaxError", put(tbl, item, "n = ", nil, nil, putRVOCCF)},
		{"DeleteRVOCCFMissingKey", del(tbl, noSK, "", nil, nil, delRVOCCF)},
		{"UpdateRVOCCFMissingKey", update(tbl, noSK, "SET n = :v", nil, vx, updRVOCCF)},
		// where ReturnConsumedCapacity, ReturnValues and RVOCCF sit against each other and the expressions
		{"PutBadCapacityRVOCCF", put(tbl, item, "", nil, nil, func(in *dynamodb.PutItemInput) { putCap(in); putRVOCCF(in) })},
		{"PutBadCapacityBadReturnValues", put(tbl, item, "", nil, nil, func(in *dynamodb.PutItemInput) { putCap(in); in.ReturnValues = badRV })},
		{"PutBadCapacitySyntaxError", put(tbl, item, "n = ", nil, nil, putCap)},
		{"PutBadCapacityUndefinedValue", put(tbl, item, "n = :x", nil, nil, putCap)},
		{"PutBadReturnValuesRVOCCF", put(tbl, item, "", nil, nil, func(in *dynamodb.PutItemInput) { in.ReturnValues = badRV; putRVOCCF(in) })},
		{"PutBadReturnValuesMissingKey", put(tbl, itemNoSK, "", nil, nil, func(in *dynamodb.PutItemInput) { in.ReturnValues = badRV })},
		{"PutBadReturnValuesSyntaxError", put(tbl, item, "n = ", nil, nil, func(in *dynamodb.PutItemInput) { in.ReturnValues = badRV })},
		{"PutBadReturnValuesMissingTable", put(missing, item, "", nil, nil, func(in *dynamodb.PutItemInput) { in.ReturnValues = badRV })},
		{"UpdateBadCapacityRVOCCF", update(tbl, okKey, "SET n = :v", nil, vx, func(in *dynamodb.UpdateItemInput) { updCap(in); updRVOCCF(in) })},
		{"UpdateBadCapacitySyntaxError", update(tbl, okKey, "SET", nil, nil, updCap)},
		{"UpdateBadCapacityUndefinedValue", update(tbl, okKey, "SET n = :x", nil, nil, updCap)},
		{"DeleteBadCapacityRVOCCF", del(tbl, okKey, "", nil, nil, func(in *dynamodb.DeleteItemInput) { delCap(in); delRVOCCF(in) })},
		{"DeleteBadCapacityBadReturnValues", del(tbl, okKey, "", nil, nil, func(in *dynamodb.DeleteItemInput) { delCap(in); delRV(in) })},
		{"DeleteBadCapacitySyntaxError", del(tbl, okKey, "n = ", nil, nil, delCap)},
		{"DeleteBadReturnValuesRVOCCF", del(tbl, okKey, "", nil, nil, func(in *dynamodb.DeleteItemInput) { delRV(in); delRVOCCF(in) })},
		{"DeleteBadReturnValuesMissingKey", del(tbl, noSK, "", nil, nil, delRV)},
		{"DeleteBadReturnValuesMissingTable", del(missing, okKey, "", nil, nil, delRV)},
		{"DeleteBadReturnValuesSyntaxError", del(tbl, okKey, "n = ", nil, nil, delRV)},
		{"GetBadCapacityUnusedName", get(tbl, okKey, "pk", unusedName, getCap)},
		{"GetBadCapacitySyntaxError", get(tbl, okKey, "a,", nil, getCap)},
		{"GetUnusedNameMissingKey", get(tbl, noSK, "pk", unusedName, nil)},
		{"GetUnusedNameMissingTable", get(missing, okKey, "pk", unusedName, nil)},
		{"QueryBadCapacityMissingTable", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: missing, KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: ekItem{":p": ekS("a")},
				ReturnConsumedCapacity: badCapacity,
			})

			return fuzzErrString(err)
		}},
		{"ScanBadCapacityMissingTable", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: missing, ReturnConsumedCapacity: badCapacity})

			return fuzzErrString(err)
		}},
		{"QueryBadCapacityUnusedValue", query(ekItem{":p": ekS("a"), ":u": ekS("y")}, func(in *dynamodb.QueryInput) { in.ReturnConsumedCapacity = badCapacity })},
		{"BatchGetBadCapacityMissingTable", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
				RequestItems:           map[string]dynamodbtypes.KeysAndAttributes{"no-such-table": {Keys: []ekItem{okKey}}},
				ReturnConsumedCapacity: badCapacity,
			})

			return fuzzErrString(err)
		}},
		{"TransactGetBadCapacityMissingTable", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
				TransactItems:          []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: missing, Key: okKey}}},
				ReturnConsumedCapacity: badCapacity,
			})

			return fuzzErrString(err)
		}},
		// the order of the placeholder-map checks against the key, RVOCCF and the table (PutItem,
		// DeleteItem, GetItem)
		{"PutMissingKeyValuesWithoutExpression", put(tbl, itemNoSK, "", nil, ekItem{":u": ekS("y")}, nil)},
		{"PutEmptyKeyValuesWithoutExpression", put(tbl, ekItem{"pk": ekS("a"), "sk": ekS("")}, "", nil, ekItem{":u": ekS("y")}, nil)},
		{"PutValuesWithoutExpressionRVOCCF", put(tbl, item, "", nil, ekItem{":u": ekS("y")}, putRVOCCF)},
		{"PutMissingKeyBadNameKey", put(tbl, itemNoSK, "attribute_not_exists(#a)", map[string]string{"a": "a"}, nil, nil)},
		{"PutMissingKeyBadValueKey", put(tbl, itemNoSK, "n = :a", nil, ekItem{"a": ekS("x")}, nil)},
		{"PutBadNameKeyRVOCCF", put(tbl, item, "attribute_not_exists(#a)", map[string]string{"a": "a"}, nil, putRVOCCF)},
		{"PutBadValueKeyRVOCCF", put(tbl, item, "n = :a", nil, ekItem{"a": ekS("x")}, putRVOCCF)},
		{"PutMissingKeyBadNumberValue", put(tbl, itemNoSK, "n = :v", nil, ekItem{":v": badNumber}, nil)},
		{"PutLongNameKeyMissingTable", put(missing, item, "attribute_not_exists(#a)", map[string]string{"#" + strings.Repeat("a", 255): "a"}, nil, nil)},
		{"PutLongValueKeyMissingTable", put(missing, item, "n = :a", nil, ekItem{":" + strings.Repeat("a", 255): ekS("x")}, nil)},
		{"DeleteMissingKeyBadNameKey", del(tbl, noSK, "attribute_exists(#a)", map[string]string{"a": "a"}, nil, nil)},
		{"DeleteMissingKeyBadValueKey", del(tbl, noSK, "n = :a", nil, ekItem{"a": ekS("x")}, nil)},
		{"DeleteMissingKeyValuesWithoutExpression", del(tbl, noSK, "", nil, ekItem{":u": ekS("y")}, nil)},
		{"DeleteValuesWithoutExpressionRVOCCF", del(tbl, okKey, "", nil, ekItem{":u": ekS("y")}, delRVOCCF)},
		{"DeleteBadNameKeyRVOCCF", del(tbl, okKey, "attribute_exists(#a)", map[string]string{"a": "a"}, nil, delRVOCCF)},
		{"DeleteLongNameKeyMissingTable", del(missing, okKey, "attribute_exists(#a)", map[string]string{"#" + strings.Repeat("a", 255): "a"}, nil, nil)},
		{"GetBadNameKeyMissingKey", get(tbl, noSK, "#a", map[string]string{"a": "a"}, nil)},
		{"GetNamesWithoutProjectionMissingKey", get(tbl, noSK, "", unusedName, nil)},
		{"GetLongNameKeyMissingTable", get(missing, okKey, "#a", map[string]string{"#" + strings.Repeat("a", 255): "a"}, nil)},
		{"PutValuesWithoutExpressionMissingTable", put(missing, item, "", nil, ekItem{":u": ekS("y")}, nil)},
		{"DeleteValuesWithoutExpressionMissingTable", del(missing, okKey, "", nil, ekItem{":u": ekS("y")}, nil)},
		{"GetNamesWithoutProjectionMissingTable", get(missing, okKey, "", unusedName, nil)},
		{"UpdateValuesWithoutExpressionMissingTable", update(missing, okKey, "", nil, ekItem{":u": ekS("y")}, nil)},
		{"UpdateLongNameKeyMissingTable", update(missing, okKey, "SET #a = :v", map[string]string{"#" + strings.Repeat("a", 255): "a"}, vx, nil)},
		// TransactWriteItems, #384 and #345
		{"TransactWriteUnusedNameEmptyItem", func(ctx context.Context, c *dynamodb.Client) string {
			_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: tbl, Key: okKey, ConditionExpression: aws.String("attribute_exists(pk)"), ExpressionAttributeNames: unusedName,
				}},
				{},
			}})

			return fuzzErrString(err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runMaskedEnumOrder(t, ahead, tt.name, "", voRun(tt.fn)) })
	}
}
