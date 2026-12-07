package core

import (
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

var tableName = "pokemons"

type pokemon struct {
	ID         string   `json:"id"`
	Type       string   `json:"type"`
	SecondType string   `json:"second_type"`
	Name       string   `json:"name"`
	Level      int64    `json:"lvl"`
	Moves      []string `json:"moves" dynamodbav:"moves,stringset,omitempty"`
	Local      []string `json:"local"`
}

func createPokemon(creature pokemon) map[string]*types.Item {
	item := map[string]*types.Item{
		"id":   {S: new(creature.ID)},
		"type": {S: new(creature.Type)},
		"name": {S: new(creature.Name)},
	}

	return item
}

// primaryKeyFromPokemonItem returns only the attributes used in createPokemonTable's primary key (id + name).
func primaryKeyFromPokemonItem(item map[string]*types.Item) map[string]*types.Item {
	return map[string]*types.Item{
		"id":   item["id"],
		"name": item["name"],
	}
}

func createPokemonTable() (*Table, error) {
	table := NewTable(tableName)

	table.AttributesDef = map[string]string{"id": "S", "name": "S"}
	table.KeySchema = keySchema{"id", "name", false}
	invertStr, allStr := "invert", "ALL"
	globalSecondaryIndexes := []*types.GlobalSecondaryIndex{
		{
			ProvisionedThroughput: &types.ProvisionedThroughput{
				ReadCapacityUnits:  1,
				WriteCapacityUnits: 1,
			},
			IndexName: &invertStr,
			KeySchema: []*types.KeySchemaElement{
				{
					AttributeName: "id",
					KeyType:       "HASH",
				},
				{
					AttributeName: "name",
					KeyType:       "RANGE",
				},
			},
			Projection: &types.Projection{
				ProjectionType: &allStr,
			},
		},
	}

	globalSecondaryIndexes[0].ProvisionedThroughput = &types.ProvisionedThroughput{
		ReadCapacityUnits:  1,
		WriteCapacityUnits: 1,
	}

	err := table.AddGlobalIndexes(globalSecondaryIndexes)
	if err != nil {
		return nil, err
	}

	return table, nil
}

func createLocalSecondaryIndex() []*types.LocalSecondaryIndex {
	return []*types.LocalSecondaryIndex{
		{
			IndexName:  new("indexname"),
			Projection: &types.Projection{ProjectionType: new("ALL")},
		},
	}
}

func TestAddLocalIndexes(t *testing.T) {
	c := require.New(t)

	localIndexes := createLocalSecondaryIndex()
	newTable := NewTable(tableName)

	// a table with no sort key takes no local index
	err := newTable.AddLocalIndexes(localIndexes)
	c.Contains(err.Error(), "Local Secondary indices are not allowed on hash tables, only hash and range tables")

	newTable, err = createPokemonTable()
	c.NoError(err)

	err = newTable.AddLocalIndexes(localIndexes)
	c.Contains(err.Error(), " No defined key schema.")

	localIndexes[0].KeySchema = []*types.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}}

	err = newTable.AddLocalIndexes(localIndexes)
	c.Contains(err.Error(), "Local secondary indices must have a range key")

	localIndexes[0].KeySchema = []*types.KeySchemaElement{{AttributeName: "name", KeyType: "HASH"}, {AttributeName: "id", KeyType: "RANGE"}}

	err = newTable.AddLocalIndexes(localIndexes)
	c.Contains(err.Error(), "Local Secondary indices must have the same hash key as the main table")

	localIndexes[0].KeySchema = []*types.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}, {AttributeName: "missing", KeyType: "RANGE"}}

	err = newTable.AddLocalIndexes(localIndexes)
	c.Contains(err.Error(), "Local Secondary Index range key not specified in Attribute Definitions.Type unknown.")

	localIndexes[0].KeySchema = []*types.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}, {AttributeName: "name", KeyType: "RANGE"}}

	err = newTable.AddLocalIndexes(localIndexes)
	c.NoError(err)

	// DynamoDB Local takes an empty list of local indexes
	c.NoError(newTable.AddLocalIndexes([]*types.LocalSecondaryIndex{}))
}

func TestIndexKind(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	localIndexes := createLocalSecondaryIndex()
	localIndexes[0].KeySchema = []*types.KeySchemaElement{
		{AttributeName: "id", KeyType: "HASH"},
		{AttributeName: "name", KeyType: "RANGE"},
	}
	c.NoError(newTable.AddLocalIndexes(localIndexes))

	c.Equal("GSI", newTable.IndexKind("invert"))
	c.Equal("LSI", newTable.IndexKind("indexname"))
	c.Equal("", newTable.IndexKind(PrimaryIndexName))
	c.Equal("", newTable.IndexKind("does-not-exist"))
}

func TestTableIndexesDescription(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	localIndexes := createLocalSecondaryIndex()
	localIndexes[0].KeySchema = []*types.KeySchemaElement{
		{AttributeName: "id", KeyType: "HASH"},
		{AttributeName: "name", KeyType: "RANGE"},
	}
	c.NoError(newTable.AddLocalIndexes(localIndexes))

	_, lsi := newTable.IndexesDescription()
	c.Len(lsi, 1)
	c.Equal("indexname", *lsi[0].IndexName)
}

func TestApplyIndexChange(t *testing.T) {
	c := require.New(t)

	hashKey := []*types.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}}
	create := gsiCreate(new("indexname"), hashKey, gsiAllProjection())
	newTable := NewTable(tableName)

	err := newTable.ApplyIndexChange(create)
	c.Contains(err.Error(), "No provisioned throughput specified for the global secondary index")

	newTable.BillingMode = new("PAY_PER_REQUEST")
	err = newTable.ApplyIndexChange(create)
	c.Contains(err.Error(), "Attribute id is not defined in AttributeDefinitions")

	newTable, err = createPokemonTable()
	c.NoError(err)

	newTable.BillingMode = new("PAY_PER_REQUEST")
	c.NoError(newTable.CreatePrimaryIndex(&types.CreateTableInput{KeySchema: hashKey}))

	c.NoError(newTable.ApplyIndexChange(create))
	c.Contains(newTable.Indexes, "indexname")

	c.NoError(newTable.ApplyIndexChange(gsiUpdate(new("indexname"))))
	c.NoError(newTable.ApplyIndexChange(gsiDelete(new("indexname"))))
	c.NotContains(newTable.Indexes, "indexname")

	err = newTable.ApplyIndexChange(gsiDelete(new("indexname")))
	c.Contains(err.Error(), "Requested resource not found")

	err = newTable.ApplyIndexChange(&types.GlobalSecondaryIndexUpdate{})
	c.Contains(err.Error(), "Update global secondary index action is null")

	err = newTable.AddGlobalIndexes([]*types.GlobalSecondaryIndex{})
	c.Contains(err.Error(), "GSI list is empty/invalid")
}

func TestCreatePrimaryIndex(t *testing.T) {
	c := require.New(t)

	newTable := NewTable(tableName)
	createTableInput := &types.CreateTableInput{}

	err := newTable.CreatePrimaryIndex(createTableInput)
	c.Contains(err.Error(), "No defined key schema.")

	createTableInput.KeySchema = []*types.KeySchemaElement{{AttributeName: "id", KeyType: "RANGE"}}

	err = newTable.CreatePrimaryIndex(createTableInput)
	c.Contains(err.Error(), "No Hash Key specified in schema.")

	createTableInput.KeySchema = []*types.KeySchemaElement{
		{
			AttributeName: "id",
			KeyType:       "HASH",
		},
	}

	err = newTable.CreatePrimaryIndex(createTableInput)
	c.Contains(err.Error(), "Hash Key not specified in Attribute Definitions")

	newTable, err = createPokemonTable()
	c.NoError(err)

	// the capacity of the table is checked by ValidateCreate, with the indexes known
	err = newTable.CreatePrimaryIndex(createTableInput)
	c.NoError(err)

	err = newTable.ValidateCreate(createTableInput)
	c.Contains(err.Error(), "No provisioned throughput specified for the table")

	newTable.BillingMode = new("PAY_PER_REQUEST")
	err = newTable.CreatePrimaryIndex(createTableInput)
	c.NoError(err)
	c.NoError(newTable.ValidateCreate(createTableInput))
}

func TestValidateKeyAttributeScalarTypesPrimaryIndex(t *testing.T) {
	c := require.New(t)

	tbl := NewTable(tableName)
	tbl.BillingMode = new("PAY_PER_REQUEST")
	tbl.AttributesDef = map[string]string{"pk": "BOOL"}
	err := tbl.CreatePrimaryIndex(&types.CreateTableInput{
		KeySchema: []*types.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}},
	})
	c.Error(err)
	c.Contains(err.Error(), "pk")
	c.Contains(err.Error(), "BOOL")
	c.Contains(err.Error(), "S, N, or B")

	tbl.AttributesDef = map[string]string{"pk": "S", "sk": "L"}
	err = tbl.CreatePrimaryIndex(&types.CreateTableInput{
		KeySchema: []*types.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
			{AttributeName: "sk", KeyType: "RANGE"},
		},
	})
	c.Error(err)
	c.Contains(err.Error(), "sk")
	c.Contains(err.Error(), "L")

	tbl.AttributesDef = map[string]string{"pk": "N"}
	err = tbl.CreatePrimaryIndex(&types.CreateTableInput{
		KeySchema: []*types.KeySchemaElement{{AttributeName: "pk", KeyType: "HASH"}},
	})
	c.NoError(err)

	tbl.AttributesDef = map[string]string{"pk": "B", "sk": "N"}
	err = tbl.CreatePrimaryIndex(&types.CreateTableInput{
		KeySchema: []*types.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
			{AttributeName: "sk", KeyType: "RANGE"},
		},
	})
	c.NoError(err)
}

func TestValidateKeyAttributeScalarTypesGSI(t *testing.T) {
	c := require.New(t)

	tbl := NewTable(tableName)
	tbl.BillingMode = new("PAY_PER_REQUEST")
	tbl.AttributesDef = map[string]string{"pk": "S", "gsi_h": "BOOL"}
	idxName := "by-bool"
	err := tbl.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		IndexName:  &idxName,
		KeySchema:  []*types.KeySchemaElement{{AttributeName: "gsi_h", KeyType: "HASH"}},
		Projection: &types.Projection{ProjectionType: aws.String("ALL")},
	}})
	c.Error(err)
	c.Contains(err.Error(), "Global Secondary Index ")
	c.Contains(err.Error(), "gsi_h")
	c.Contains(err.Error(), "BOOL")

	tbl.AttributesDef = map[string]string{"pk": "S", "gsi_h": "N", "gsi_r": "M"}
	idxName = "by-map"
	err = tbl.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		IndexName: &idxName,
		KeySchema: []*types.KeySchemaElement{
			{AttributeName: "gsi_h", KeyType: "HASH"},
			{AttributeName: "gsi_r", KeyType: "RANGE"},
		},
		Projection: &types.Projection{ProjectionType: aws.String("ALL")},
	}})
	c.Error(err)
	c.Contains(err.Error(), "gsi_r")
	c.Contains(err.Error(), "M")

	tbl.AttributesDef = map[string]string{"pk": "S", "gsi_h": "B", "gsi_r": "N"}
	idxName = "by-bin"
	err = tbl.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		IndexName: &idxName,
		KeySchema: []*types.KeySchemaElement{
			{AttributeName: "gsi_h", KeyType: "HASH"},
			{AttributeName: "gsi_r", KeyType: "RANGE"},
		},
		Projection: &types.Projection{ProjectionType: aws.String("ALL")},
	}})
	c.NoError(err)
}

func TestValidateKeyAttributeScalarTypesLSI(t *testing.T) {
	c := require.New(t)

	tbl := NewTable(tableName)
	tbl.BillingMode = new("PAY_PER_REQUEST")
	tbl.AttributesDef = map[string]string{"pk": "S", "sk": "S", "lsi_r": "BOOL"}
	tbl.KeySchema = keySchema{HashKey: "pk", RangeKey: "sk"}
	idxName := "lsi-bad"
	err := tbl.AddLocalIndexes([]*types.LocalSecondaryIndex{{
		IndexName: &idxName,
		KeySchema: []*types.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
			{AttributeName: "lsi_r", KeyType: "RANGE"},
		},
		Projection: &types.Projection{ProjectionType: aws.String("ALL")},
	}})
	c.Error(err)
	c.Contains(err.Error(), "Local Secondary Index ")
	c.Contains(err.Error(), "lsi_r")

	tbl.AttributesDef = map[string]string{"pk": "S", "sk": "S", "lsi_r": "B"}
	idxName = "lsi-ok"
	err = tbl.AddLocalIndexes([]*types.LocalSecondaryIndex{{
		IndexName: &idxName,
		KeySchema: []*types.KeySchemaElement{
			{AttributeName: "pk", KeyType: "HASH"},
			{AttributeName: "lsi_r", KeyType: "RANGE"},
		},
		Projection: &types.Projection{ProjectionType: aws.String("ALL")},
	}})
	c.NoError(err)
}

func TestCreateTableIndexes(t *testing.T) {
	c := require.New(t)

	newTable := NewTable(tableName)
	newTable.AttributesDef = map[string]string{"partition": "S", "range": "S"}
	c.Equal(newTable.Name, tableName)

	invertStr, allStr := "invert", "ALL"
	globalSecondaryIndexes := []*types.GlobalSecondaryIndex{
		{
			IndexName: &invertStr,
			KeySchema: []*types.KeySchemaElement{
				{
					AttributeName: "range",
					KeyType:       "HASH",
				},
				{
					AttributeName: "no_defined",
					KeyType:       "RANGE",
				},
			},
			Projection: &types.Projection{
				ProjectionType: &allStr,
			},
		},
	}

	err := newTable.AddGlobalIndexes(globalSecondaryIndexes)
	c.Contains(err.Error(), "No provisioned throughput specified for the global secondary index")

	globalSecondaryIndexes[0].ProvisionedThroughput = &types.ProvisionedThroughput{
		ReadCapacityUnits:  1,
		WriteCapacityUnits: 1,
	}

	err = newTable.AddGlobalIndexes(globalSecondaryIndexes)
	c.Contains(err.Error(), "Attribute no_defined is not defined in AttributeDefinitions")

	globalSecondaryIndexes[0].KeySchema[1].AttributeName = "partition"

	err = newTable.AddGlobalIndexes(globalSecondaryIndexes)
	c.NoError(err)
}

func TestDescriptionTable(t *testing.T) {
	c := require.New(t)

	newTable := NewTable(tableName)
	newTable.AttributesDef = map[string]string{"partition": "S", "range": "S"}
	newTable.KeySchema = keySchema{"range", "HAS", false}

	invertStr, allStr := "invert", "ALL"
	globalSecondaryIndexes := []*types.GlobalSecondaryIndex{
		{
			ProvisionedThroughput: &types.ProvisionedThroughput{
				ReadCapacityUnits:  1,
				WriteCapacityUnits: 1,
			},
			IndexName: &invertStr,
			KeySchema: []*types.KeySchemaElement{
				{
					AttributeName: "range",
					KeyType:       "HASH",
				},
				{
					AttributeName: "partition",
					KeyType:       "RANGE",
				},
			},
			Projection: &types.Projection{
				ProjectionType: &allStr,
			},
		},
	}

	err := newTable.AddGlobalIndexes(globalSecondaryIndexes)
	c.NoError(err)

	d := newTable.Description(tableName)
	c.Equal(d.TableName, d.TableName)
}

func TestGetKey(t *testing.T) {
	c := require.New(t)

	newTable := NewTable(tableName)
	newTable.AttributesDef = map[string]string{"HASH": "S", "range": "S"}
	newTable.KeySchema = keySchema{"range", "HASH", false}

	k, err := newTable.KeySchema.GetKey(map[string]string{"HASH": "S", "range": "S"}, map[string]*types.Item{"range": {S: new("range")}, "HASH": {S: new("HASH")}})
	c.NoError(err)
	c.Equal(encS("range")+encS("HASH"), k)

	_, err = newTable.KeySchema.GetKey(map[string]string{"incorrect": "S", "range": "S"}, map[string]*types.Item{"range": {S: new("range")}, "HASH": {S: new("HASH")}})
	c.EqualError(err, `Invalid attribute value type | field: HASH`)

	_, err = newTable.KeySchema.GetKey(map[string]string{"HASH": "S", "": "S"}, map[string]*types.Item{"range": {S: new("range")}, "HASH": {S: new("HASH")}})
	c.EqualError(err, `Invalid attribute value type | field: range`)

	newTable.KeySchema = keySchema{"", "", true}
	_, err = newTable.KeySchema.GetKey(map[string]string{"incorrect": "S", "range": "S"}, map[string]*types.Item{"range": {S: new("range")}, "HASH": {S: new("HASH")}})
	c.NoError(err)
}

func TestGetKeys(t *testing.T) {
	c := require.New(t)

	val := GetKeyAt([]string{"gk"}, 0, 0, true)
	c.Equal(val, "gk")

	val = GetKeyAt([]string{"gk"}, 1, 0, false)
	c.Equal(val, "gk")

	val = GetKeyAt([]string{"gk"}, 0, 0, true)
	c.Equal(val, "gk")

	val = GetKeyAt([]string{"gk"}, 1, 0, false)
	c.Equal(val, "gk")
}

func TestDeleteItem(t *testing.T) {
	c := require.New(t)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	newTable, err := createPokemonTable()
	c.NoError(err)

	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}

	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "002",
		Type: "grass",
		Name: "Ivysaur",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "003",
		Type: "grass",
		Name: "Venusaur",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)
	c.Len(newTable.Data, 3)

	inp := &types.DeleteItemInput{
		Key: map[string]*types.Item{
			"id":   {S: new("002")},
			"name": {S: new("Ivysaur")},
		},
		TableName: &newTable.Name,
	}

	_, err = newTable.Delete(inp)
	c.NoError(err)
	c.Len(newTable.Data, 2)

	_, err = newTable.Delete(inp)
	c.NoError(err)
	c.Len(newTable.Data, 2)

	inp = &types.DeleteItemInput{
		Key: map[string]*types.Item{
			"id": {S: new("123")},
		},
		TableName: &newTable.Name,
	}

	_, err = newTable.Delete(inp)
	c.EqualError(err, `ValidationException: The number of conditions on the keys is invalid | expected keys: 2; got keys: 1`)
}

func TestDeleteIndex(t *testing.T) {
	c := require.New(t)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	newTable, err := createPokemonTable()
	c.NoError(err)

	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}

	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "002",
		Type: "grass",
		Name: "Ivysaur",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "003",
		Type: "grass",
		Name: "Venusaur",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)
	c.Len(newTable.Data, 3)

	inp := &types.DeleteItemInput{
		Key: map[string]*types.Item{
			"id":   {S: new("002")},
			"name": {S: new("Ivysaur")},
		},
		TableName: &newTable.Name,
	}

	index := newTable.Indexes["invert"]
	index.sortedKeys = []string{"key1", "key2"}
	newTable.Indexes["invert"] = index

	_, err = newTable.Delete(inp)
	c.NoError(err)
}

func TestSearchData(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	queryInput := QueryInput{Scan: true}

	result, lastItem, err := searchData(newTable, queryInput)
	c.NoError(err)
	c.Equal([]map[string]*types.Item{}, result)
	c.Nil(lastItem)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}

	_, err = newTable.Put(input)
	c.NoError(err)

	queryInput = QueryInput{
		KeyConditionExpression: "id = :id",
		ExpressionAttributeValues: map[string]*types.Item{
			":id": {S: new("002")},
		},
	}

	result, lastItem, err = searchData(newTable, queryInput)
	c.NoError(err)
	c.Equal([]map[string]*types.Item{}, result)
	c.Nil(lastItem)

	queryInput.ExpressionAttributeValues[":id"] = &types.Item{S: new("001")}
	queryInput.Aliases = input.ExpressionAttributeNames
	queryInput.Limit = 1
	queryInput.ScanIndexForward = true

	newIndex := index{
		keySchema:  keySchema{HashKey: "id"},
		sortedRefs: [][2]string{{"ref1", "ref2"}},
		sortedKeys: []string{"ref2", "ref1"},
		refs:       map[string]string{"ref1": "ref2"},
		Table:      newTable,
	}

	newTable.Indexes = map[string]*index{
		"indice": &newIndex,
	}

	queryInput.Index = "indice"

	result, lastItem, err = searchData(newTable, queryInput)
	c.NoError(err)
	c.Equal([]map[string]*types.Item{}, result)
	c.Nil(lastItem)

	queryInput.ExclusiveStartKey = newTable.KeySchema.getKeyItem(item)
	result, lastItem, err = searchData(newTable, queryInput)
	c.NoError(err)
	c.Equal([]map[string]*types.Item{}, result)
	c.Nil(lastItem)

	newIndex.Clear()

	// A Scan filter that matches nothing returns no items.
	result, _, err = searchData(newTable, QueryInput{
		Scan:             true,
		FilterExpression: "#n = :n",
		Aliases:          map[string]string{"#n": "name"},
		ExpressionAttributeValues: map[string]*types.Item{
			":n": {S: new("Charmander")},
		},
	})
	c.NoError(err)
	c.Empty(result)
}

func TestPut_duplicateSetValidationException(t *testing.T) {
	c := require.New(t)

	newTable := NewTable(tableName)
	newTable.AttributesDef = map[string]string{"id": "S", "name": "S"}
	newTable.KeySchema = keySchema{"id", "name", false}

	a, b := "x", "x"
	item := map[string]*types.Item{
		"id":   {S: new("001")},
		"name": {S: new("n")},
		"tags": {SS: []*string{&a, &b}},
	}

	_, err := newTable.Put(&types.PutItemInput{Item: item, TableName: &newTable.Name})
	c.Error(err)

	var apiErr types.Error
	c.True(errors.As(err, &apiErr))
	c.Equal("ValidationException", apiErr.Code())
	c.Contains(apiErr.Message(), "contains duplicates")
}

func TestSearchData_duplicateExpressionAttributeValues(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	a, b := "d", "d"
	_, err = newTable.SearchData(QueryInput{
		Scan:             true,
		FilterExpression: "a = :v",
		ExpressionAttributeValues: map[string]*types.Item{
			":v": {SS: []*string{&a, &b}},
		},
	})
	c.Error(err)

	var apiErr types.Error
	c.True(errors.As(err, &apiErr))
	c.Equal("ValidationException", apiErr.Code())
	c.Contains(apiErr.Message(), "contains duplicates")
}

func TestSearchData_queryDuplicateExpressionAttributeValueText(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	a, b := "d", "d"
	values := map[string]*types.Item{":v": {SS: []*string{&a, &b}}}

	// Local words the duplicate set of a Query and of a Scan alike, after the name of the value.
	want := "ExpressionAttributeValues contains invalid value: One or more parameter values were invalid: Input collection [d, d] contains duplicates for key :v | path: :v"

	for _, scan := range []bool{false, true} {
		in := QueryInput{Scan: scan, FilterExpression: "a = :v", ExpressionAttributeValues: values}
		if !scan {
			in.FilterExpression = ""
			in.KeyConditionExpression = "id = :v"
		}

		_, err = newTable.SearchData(in)
		c.Equal(want, messageOf(c, err))
	}
}

func messageOf(c *require.Assertions, err error) string {
	var apiErr types.Error

	c.True(errors.As(err, &apiErr))

	return apiErr.Message()
}

func TestSearchData_undeclaredExpressionAttributeName(t *testing.T) {
	cases := []struct {
		name  string
		input QueryInput
		label string
	}{
		{
			name:  "KeyConditionExpression",
			input: QueryInput{KeyConditionExpression: "#a = :v"},
			label: "KeyConditionExpression",
		},
		{
			name:  "FilterExpression",
			input: QueryInput{FilterExpression: "#a = :v"},
			label: "FilterExpression",
		},
		{
			name:  "ProjectionExpression",
			input: QueryInput{ProjectionExpression: "#a"},
			label: "ProjectionExpression",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := require.New(t)

			newTable, err := createPokemonTable()
			c.NoError(err)

			// Empty table: the per-item interpreter checks never run, so validation must
			// happen up front to match DynamoDB.
			_, err = newTable.SearchData(tc.input)
			c.Error(err)

			var apiErr types.Error
			c.True(errors.As(err, &apiErr))
			c.Equal("ValidationException", apiErr.Code())
			c.Contains(apiErr.Message(), "Invalid "+tc.label+": An expression attribute name used in the document path is not defined; attribute name: #a")
		})
	}
}

func TestUpdate_duplicateExpressionAttributeValues(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	_, err = newTable.Put(&types.PutItemInput{Item: item, TableName: &newTable.Name})
	c.NoError(err)

	a, b := "p", "p"
	_, err = newTable.Update(&types.UpdateItemInput{
		Key: primaryKeyFromPokemonItem(item),
		ExpressionAttributeValues: map[string]*types.Item{
			":s": {SS: []*string{&a, &b}},
		},
	})
	c.Error(err)

	var apiErr types.Error
	c.True(errors.As(err, &apiErr))
	c.Equal("ValidationException", apiErr.Code())
	c.Contains(apiErr.Message(), "contains duplicates")
}

func TestUpdate(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}

	_, err = newTable.Put(input)
	c.NoError(err)

	updateInput := &types.UpdateItemInput{}
	_, err = newTable.Update(updateInput)
	c.Contains(err.Error(), "The number of conditions on the keys is invalid")

	updateInput = &types.UpdateItemInput{
		ExpressionAttributeNames: map[string]string{
			"#id": "id",
		},
		ExpressionAttributeValues: map[string]*types.Item{
			":id": {S: new("002")},
		},
		Key: primaryKeyFromPokemonItem(item),
	}

	_, err = newTable.Update(updateInput)
	c.Contains(err.Error(), "invalid update expression")

	updateInput.ConditionExpression = new("attribute_not_exists(#id)")
	updateInput.ReturnValuesOnConditionCheckFailure = aws.String("ALL_OLD")

	_, err = newTable.Update(updateInput)

	var checkErr *types.ConditionalCheckFailedException
	c.True(errors.As(err, &checkErr))
	c.Contains(checkErr.Error(), "The conditional request failed")
	c.Len(checkErr.Item, 3)
	c.Equal("001", types.StringValue(checkErr.Item["id"].S))
	c.Equal("grass", types.StringValue(checkErr.Item["type"].S))
	c.Equal("Bulbasaur", types.StringValue(checkErr.Item["name"].S))

	updateInput.ConditionExpression = new("attribute_exists(id)")
	updateInput.UpdateExpression = "SET id = :id"
	updateInput.ReturnValues = aws.String("ALL_NEW")

	_, err = newTable.Update(updateInput)
	c.Error(err)

	var keyUpdateErr types.Error
	c.True(errors.As(err, &keyUpdateErr))
	c.Equal("ValidationException", keyUpdateErr.Code())
	c.Contains(keyUpdateErr.Message(), "Cannot update attribute id")
	c.Contains(keyUpdateErr.Message(), "part of the key")

	newTable.Clear()
}

// A text registered with a native updater skips the syntax check, so free-form text runs (#296);
// its placeholders are still checked. A text that is not registered gets a normal syntax error.
func TestUpdate_nativeUpdaterWithFreeFormText(t *testing.T) {
	t.Parallel()

	newTable, err := createPokemonTable()
	require.NoError(t, err)

	newTable.UseNativeInterpreter = true
	nativeOf(newTable).AddUpdater(newTable.Name, "bump", func(item, _ map[string]*types.Item) {
		item["name"] = &types.Item{S: new("Bumped")}
	})

	_, err = newTable.Put(&types.PutItemInput{
		Item:      createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}),
		TableName: &newTable.Name,
	})
	require.NoError(t, err)

	input := &types.UpdateItemInput{
		TableName:        &newTable.Name,
		Key:              map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}},
		UpdateExpression: "bump",
	}

	_, err = newTable.Update(input)
	require.NoError(t, err)

	input.UpdateExpression = "bump #n"
	_, err = newTable.Update(input)
	// A text registered with a native updater skips the syntax check, since it is not DynamoDB
	// syntax; any other text, as "bump #n" here, gets a normal syntax error.
	require.ErrorContains(t, err, `Invalid UpdateExpression: Syntax error; token: "bump", near: "bump #n"`)
}

func TestUpdateMultiClauseExpression(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})
	item["lvl"] = &types.Item{N: new("1")}

	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}

	_, err = newTable.Put(input)
	c.NoError(err)

	updateInput := &types.UpdateItemInput{
		Key: primaryKeyFromPokemonItem(item),
		ExpressionAttributeNames: map[string]string{
			"#t": "type",
		},
		ExpressionAttributeValues: map[string]*types.Item{
			":new": {S: new("poison")},
			":one": {N: new("1")},
		},
		UpdateExpression: "SET #t = :new ADD lvl :one",
		ReturnValues:     aws.String("ALL_NEW"),
	}

	result, err := newTable.Update(updateInput)
	c.NoError(err)
	c.Equal("poison", types.StringValue(result["type"].S))
	c.Equal("2", types.StringValue(result["lvl"].N))

	newTable.Clear()
}

func TestUpdateReturnValuesSemantics(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	exprVals := map[string]*types.Item{":st": {S: new("poison")}}
	uexpr := "SET second_type = :st"

	run := func(id string, rv *string) map[string]*types.Item {
		t.Helper()

		item := createPokemon(pokemon{
			ID:   id,
			Type: "grass",
			Name: "Bulbasaur",
		})

		_, perr := newTable.Put(&types.PutItemInput{
			Item:      item,
			TableName: &newTable.Name,
		})
		c.NoError(perr)

		out, uerr := newTable.Update(&types.UpdateItemInput{
			TableName:                 &newTable.Name,
			Key:                       primaryKeyFromPokemonItem(item),
			ReturnValues:              rv,
			UpdateExpression:          uexpr,
			ExpressionAttributeValues: exprVals,
		})
		c.NoError(uerr)

		return out
	}

	c.Nil(run("rv-none", nil))
	c.Nil(run("rv-none-explicit", aws.String("NONE")))

	allOld := run("rv-all-old", aws.String("ALL_OLD"))
	c.Len(allOld, 3)
	c.Equal("Bulbasaur", types.StringValue(allOld["name"].S))
	c.Equal("grass", types.StringValue(allOld["type"].S))
	c.Equal("rv-all-old", types.StringValue(allOld["id"].S))

	updatedOld := run("rv-upd-old", aws.String("UPDATED_OLD"))
	c.Empty(updatedOld)

	updatedNew := run("rv-upd-new", aws.String("UPDATED_NEW"))
	c.Len(updatedNew, 1)
	c.Equal("poison", types.StringValue(updatedNew["second_type"].S))

	allNew := run("rv-all-new", aws.String("ALL_NEW"))
	c.Len(allNew, 4)
	c.Equal("poison", types.StringValue(allNew["second_type"].S))
	c.Equal("Bulbasaur", types.StringValue(allNew["name"].S))
	c.Equal("rv-all-new", types.StringValue(allNew["id"].S))

	// top-level REMOVE: UPDATED_OLD returns the removed attribute and
	// UPDATED_NEW returns nothing.
	runRemove := func(id string, rv string) map[string]*types.Item {
		t.Helper()

		item := createPokemon(pokemon{ID: id, Type: "grass", Name: "Bulbasaur"})

		_, perr := newTable.Put(&types.PutItemInput{Item: item, TableName: &newTable.Name})
		c.NoError(perr)

		out, uerr := newTable.Update(&types.UpdateItemInput{
			TableName:                &newTable.Name,
			Key:                      primaryKeyFromPokemonItem(item),
			ReturnValues:             aws.String(rv),
			UpdateExpression:         "REMOVE #n",
			ExpressionAttributeNames: map[string]string{"#n": "type"},
		})
		c.NoError(uerr)

		return out
	}

	removedOld := runRemove("rv-rm-old", "UPDATED_OLD")
	c.Len(removedOld, 1)
	c.Equal("grass", types.StringValue(removedOld["type"].S))

	c.Empty(runRemove("rv-rm-new", "UPDATED_NEW"))

	newTable.Clear()
}

// An update that creates the item has no old item, so ALL_OLD returns nothing, as DynamoDB
// does (#214).
func TestUpdateAllOldOnMissingItem(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{ID: "all-old-missing", Type: "grass", Name: "Bulbasaur"})

	out, err := newTable.Update(&types.UpdateItemInput{
		TableName:                 &newTable.Name,
		Key:                       primaryKeyFromPokemonItem(item),
		ReturnValues:              aws.String("ALL_OLD"),
		UpdateExpression:          "SET second_type = :st",
		ExpressionAttributeValues: map[string]*types.Item{":st": {S: new("poison")}},
	})
	c.NoError(err)
	c.Empty(out)

	// the item was created
	c.Len(newTable.Data, 1)

	// now it exists: ALL_OLD returns it as it was before the update
	out, err = newTable.Update(&types.UpdateItemInput{
		TableName:                 &newTable.Name,
		Key:                       primaryKeyFromPokemonItem(item),
		ReturnValues:              aws.String("ALL_OLD"),
		UpdateExpression:          "SET second_type = :st",
		ExpressionAttributeValues: map[string]*types.Item{":st": {S: new("fire")}},
	})
	c.NoError(err)
	c.Equal("poison", types.StringValue(out["second_type"].S))
	c.Equal("all-old-missing", types.StringValue(out["id"].S))
}

// What an update that creates the item returns for each ReturnValues, with and without a
// condition that passes on the missing item (#214).
func TestUpdateReturnValuesOnMissingItem(t *testing.T) {
	cases := []struct {
		name         string
		returnValues string
		condition    *string
		want         map[string]string
	}{
		{name: "ALL_OLD", returnValues: "ALL_OLD"},
		{name: "ALL_OLD with a passing condition", returnValues: "ALL_OLD", condition: aws.String("attribute_not_exists(second_type)")},
		{name: "UPDATED_OLD", returnValues: "UPDATED_OLD"},
		{name: "UPDATED_NEW", returnValues: "UPDATED_NEW", want: map[string]string{"second_type": "poison"}},
		{
			name: "ALL_NEW", returnValues: "ALL_NEW",
			want: map[string]string{"id": "missing", "name": "Bulbasaur", "second_type": "poison"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := require.New(t)

			table, err := createPokemonTable()
			c.NoError(err)

			item := createPokemon(pokemon{ID: "missing", Type: "grass", Name: "Bulbasaur"})

			out, err := table.Update(&types.UpdateItemInput{
				TableName:                 &table.Name,
				Key:                       primaryKeyFromPokemonItem(item),
				ReturnValues:              aws.String(tc.returnValues),
				ConditionExpression:       tc.condition,
				UpdateExpression:          "SET second_type = :st",
				ExpressionAttributeValues: map[string]*types.Item{":st": {S: new("poison")}},
			})
			c.NoError(err)
			c.Len(table.Data, 1)

			got := map[string]string{}
			for k, v := range out {
				got[k] = types.StringValue(v.S)
			}

			if len(tc.want) == 0 {
				c.Empty(got)
				return
			}

			c.Equal(tc.want, got)
		})
	}
}

func TestUpdateInvalidReturnValues(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "bad-rv",
		Type: "grass",
		Name: "Bulbasaur",
	})

	_, err = newTable.Put(&types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	})
	c.NoError(err)

	_, err = newTable.Update(&types.UpdateItemInput{
		TableName:                 &newTable.Name,
		Key:                       primaryKeyFromPokemonItem(item),
		ReturnValues:              aws.String("NOT_A_REAL_MODE"),
		UpdateExpression:          "SET #n = :new",
		ExpressionAttributeNames:  map[string]string{"#n": "type"},
		ExpressionAttributeValues: map[string]*types.Item{":new": {S: new("X")}},
	})
	c.Error(err)
	c.Contains(err.Error(), "Return values set to invalid value")

	newTable.Clear()
}

func TestUpdateDeleteFromMissingSet(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})

	_, err = newTable.Put(&types.PutItemInput{Item: item, TableName: &newTable.Name})
	c.NoError(err)

	deleteFromMoves := func(key map[string]*types.Item) map[string]*types.Item {
		got, uErr := newTable.Update(&types.UpdateItemInput{
			TableName:        &newTable.Name,
			Key:              key,
			UpdateExpression: "DELETE moves :m",
			ExpressionAttributeValues: map[string]*types.Item{
				":m": {SS: []*string{aws.String("tackle")}},
			},
			ReturnValues: aws.String("ALL_NEW"),
		})
		c.NoError(uErr)

		return got
	}

	got := deleteFromMoves(primaryKeyFromPokemonItem(item))
	c.NotContains(got, "moves")
	c.Equal(item, got)

	missingKey := map[string]*types.Item{"id": {S: aws.String("002")}, "name": {S: aws.String("Ivysaur")}}

	got = deleteFromMoves(missingKey)
	c.Equal(missingKey, got)
}

func TestUpdateDeleteLastSetElementsRemovesAttribute(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	item["moves"] = &types.Item{SS: []*string{aws.String("tackle")}}

	_, err = newTable.Put(&types.PutItemInput{Item: item, TableName: &newTable.Name})
	c.NoError(err)

	got, err := newTable.Update(&types.UpdateItemInput{
		TableName:        &newTable.Name,
		Key:              primaryKeyFromPokemonItem(item),
		UpdateExpression: "DELETE moves :m",
		ExpressionAttributeValues: map[string]*types.Item{
			":m": {SS: []*string{aws.String("tackle")}},
		},
		ReturnValues: aws.String("ALL_NEW"),
	})
	c.NoError(err)
	c.NotContains(got, "moves")

	stored, err := newTable.Update(&types.UpdateItemInput{
		TableName:        &newTable.Name,
		Key:              primaryKeyFromPokemonItem(item),
		UpdateExpression: "SET nickname = :n",
		ExpressionAttributeValues: map[string]*types.Item{
			":n": {S: aws.String("bulba")},
		},
		ReturnValues: aws.String("ALL_NEW"),
	})
	c.NoError(err)
	c.NotContains(stored, "moves")
}

func TestUpdateDuplicateClauseKeywordError(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}

	_, err = newTable.Put(input)
	c.NoError(err)

	updateInput := &types.UpdateItemInput{
		Key: primaryKeyFromPokemonItem(item),
		ExpressionAttributeNames: map[string]string{
			"#t": "type",
		},
		ExpressionAttributeValues: map[string]*types.Item{
			":a": {S: new("x")},
			":b": {S: new("y")},
		},
		UpdateExpression: "SET #t = :a SET extra = :b",
	}

	_, err = newTable.Update(updateInput)
	c.Error(err)
	c.ErrorContains(err, `Invalid UpdateExpression: The "SET" section can only be used once in an update expression;`)

	newTable.Clear()
}

func TestPutItem(t *testing.T) {
	c := require.New(t)

	newTable := NewTable(tableName)

	item := map[string]*types.Item{
		"id":        {S: new("123")},
		"name":      {S: new("Lili")},
		"last_name": {S: new("Cruz")},
	}

	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}

	_, err := newTable.Put(input)
	c.EqualError(err, `ValidationException: One of the required keys was not given a value | field: `)

	newTable.AttributesDef = map[string]string{"id": "S", "name": "S"}
	newTable.KeySchema = keySchema{"id", "name", false}

	condExp := "attribute_not_exists(#id)"
	input.ConditionExpression = &condExp
	input.ExpressionAttributeNames = map[string]string{
		"#id": "id",
	}

	input.ExpressionAttributeValues = map[string]*types.Item{
		":id": {S: new("456")},
	}

	_, err = newTable.Put(input)
	c.NoError(err)
}

func TestPutItemOverwriteReconcilesGSIKey(t *testing.T) {
	c := require.New(t)

	newTable := NewTable(tableName)
	newTable.AttributesDef = map[string]string{"id": "S", "type": "S"}
	newTable.KeySchema = keySchema{"id", "", false}

	indexName, allStr := "by-type", "ALL"
	err := newTable.AddGlobalIndexes([]*types.GlobalSecondaryIndex{
		{
			ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
			IndexName:             &indexName,
			KeySchema: []*types.KeySchemaElement{
				{AttributeName: "type", KeyType: "HASH"},
			},
			Projection: &types.Projection{ProjectionType: &allStr},
		},
	})
	c.NoError(err)

	put := func(id, typ string) {
		_, perr := newTable.Put(&types.PutItemInput{
			Item:      map[string]*types.Item{"id": {S: new(id)}, "type": {S: new(typ)}},
			TableName: &newTable.Name,
		})
		c.NoError(perr)
	}

	queryByType := func(typ string) []map[string]*types.Item {
		res, qerr := newTable.SearchData(QueryInput{
			Index:                     "by-type",
			KeyConditionExpression:    "#type = :type",
			Aliases:                   map[string]string{"#type": "type"},
			ExpressionAttributeValues: map[string]*types.Item{":type": {S: new(typ)}},
			ScanIndexForward:          true,
		})
		c.NoError(qerr)

		return res.Items
	}

	put("001", "grass")
	c.Len(queryByType("grass"), 1)

	// Overwriting the same primary key with a changed GSI key must move the
	// projection: the new key becomes searchable and the old one is dropped.
	put("001", "fire")
	c.Len(queryByType("fire"), 1)
	c.Len(queryByType("grass"), 0)
}

func TestGetItem(t *testing.T) {
	c := require.New(t)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	newTable, err := createPokemonTable()
	c.NoError(err)

	newTable.Data = map[string]map[string]*types.Item{
		"item": item,
	}

	resultItem := newTable.getItem("item")
	c.Equal(item, resultItem)
}

func TestGetLastKey(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	newIndex := &index{
		sortedRefs: [][2]string{{"ref1", "ref2"}},
		sortedKeys: []string{"ref2", "ref1"},
		refs:       map[string]string{"ref1": "ref2"},
		Table:      newTable,
	}

	result := newTable.getLastKey(item, 1, 1, 1, 2, newIndex)
	c.Equal(item["id"], result["id"])
}

func TestInterpreterMatch(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	newTable.UseNativeInterpreter = true

	err = newTable.interpreterUpdate(interpreter.UpdateInput{})
	c.Contains(err.Error(), "unsupported expression or attribute type:")

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	newTable.UseNativeInterpreter = true
	matchInput := interpreter.MatchInput{
		TableName:  tableName,
		Expression: "#id = :id",
		Item:       item,
		Attributes: map[string]*types.Item{
			":id": {
				S: new("001"),
			},
		},
		Aliases: map[string]string{
			"#id": "id",
		},
		ExpressionType: interpreter.ExpressionTypeConditional,
	}

	matched, err := newTable.InterpreterMatch(matchInput)
	c.NoError(err)
	c.True(matched)

	matchInput = interpreter.MatchInput{
		TableName: tableName,
	}

	_, err = newTable.InterpreterMatch(matchInput)
	c.Error(err)

	newTable.UseNativeInterpreter = false
	matchInput.Expression = "bad_expression(id)"

	_, err = newTable.InterpreterMatch(matchInput)
	c.Error(err)
}

func TestMatchKey(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	queryInput := QueryInput{
		ExpressionAttributeValues: map[string]*types.Item{
			":id": {S: new("001")},
		},
		Aliases: map[string]string{
			"#id": "id",
		},
		KeyConditionExpression: "#id = :id",
		FilterExpression:       "#id = :id",
		ConditionExpression:    new("attribute_exists(id)"),
	}

	expresionType, ok, err := newTable.matchKey(queryInput, item)
	c.NoError(err)
	c.True(ok)
	c.NotNil(expresionType)
}

func TestValidatePrimaryKeyMap_TableMethod(t *testing.T) {
	c := require.New(t)

	table := NewTable("pk_test")
	table.AttributesDef = map[string]string{"id": "S"}
	table.KeySchema = keySchema{"id", "", false}

	err := table.ValidatePrimaryKeyMap(map[string]*types.Item{})
	c.Error(err)
	c.Contains(err.Error(), "invalid")

	err = table.ValidatePrimaryKeyMap(map[string]*types.Item{"id": {S: aws.String("1")}})
	c.NoError(err)
}

func TestGSIUpdateMovesSecondaryIndexKey(t *testing.T) {
	c := require.New(t)

	table := NewTable("gsi_move")
	table.AttributesDef = map[string]string{"id": "S", "seg": "S"}
	table.KeySchema = keySchema{"id", "", false}

	idxName := "by_seg"
	allStr := "ALL"

	err := table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		ProvisionedThroughput: &types.ProvisionedThroughput{
			ReadCapacityUnits:  1,
			WriteCapacityUnits: 1,
		},
		IndexName: &idxName,
		KeySchema: []*types.KeySchemaElement{
			{AttributeName: "seg", KeyType: "HASH"},
		},
		Projection: &types.Projection{ProjectionType: &allStr},
	}})
	c.NoError(err)

	idVal := "1"
	aVal := "alpha"
	bVal := "beta"

	_, err = table.Put(&types.PutItemInput{
		TableName: aws.String(table.Name),
		Item: map[string]*types.Item{
			"id":  {S: &idVal},
			"seg": {S: &aVal},
		},
	})
	c.NoError(err)

	queryBySeg := func(seg string) []map[string]*types.Item {
		t.Helper()

		res, qerr := table.SearchData(QueryInput{
			Index:                  idxName,
			KeyConditionExpression: "#s = :s",
			Aliases:                map[string]string{"#s": "seg"},
			ExpressionAttributeValues: map[string]*types.Item{
				":s": {S: &seg},
			},
			ScanIndexForward: true,
		})
		c.NoError(qerr)

		return res.Items
	}

	matched := queryBySeg(aVal)
	c.Len(matched, 1)
	c.Equal(idVal, *matched[0]["id"].S)
	c.Equal(aVal, *matched[0]["seg"].S)
	c.Empty(queryBySeg(bVal))

	_, err = table.Update(&types.UpdateItemInput{
		TableName: aws.String(table.Name),
		Key: map[string]*types.Item{
			"id": {S: &idVal},
		},
		UpdateExpression: "SET seg = :b",
		ExpressionAttributeValues: map[string]*types.Item{
			":b": {S: &bVal},
		},
	})
	c.NoError(err)

	matched = queryBySeg(bVal)
	c.Len(matched, 1)
	c.Equal(idVal, *matched[0]["id"].S)
	c.Equal(bVal, *matched[0]["seg"].S)
	c.Empty(queryBySeg(aVal))
}

func newSegIndexTable(t *testing.T) (*Table, func(seg string) []map[string]*types.Item) {
	t.Helper()
	c := require.New(t)

	table := NewTable("gsi_seg")
	table.AttributesDef = map[string]string{"id": "S", "seg": "S"}
	table.KeySchema = keySchema{"id", "", false}

	idxName, allStr := "by_seg", "ALL"

	err := table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
		IndexName:             &idxName,
		KeySchema:             []*types.KeySchemaElement{{AttributeName: "seg", KeyType: "HASH"}},
		Projection:            &types.Projection{ProjectionType: &allStr},
	}})
	c.NoError(err)

	query := func(seg string) []map[string]*types.Item {
		t.Helper()

		res, qerr := table.SearchData(QueryInput{
			Index:                     idxName,
			KeyConditionExpression:    "seg = :s",
			ExpressionAttributeValues: map[string]*types.Item{":s": {S: new(seg)}},
			ScanIndexForward:          true,
		})
		c.NoError(qerr)

		return res.Items
	}

	return table, query
}

func TestGSIUpdateAddsSecondaryIndexKey(t *testing.T) {
	c := require.New(t)
	table, query := newSegIndexTable(t)

	put := func(item map[string]*types.Item) {
		_, err := table.Put(&types.PutItemInput{TableName: aws.String(table.Name), Item: item})
		c.NoError(err)
	}

	put(map[string]*types.Item{"id": {S: new("0")}, "seg": {S: new("other")}})
	put(map[string]*types.Item{"id": {S: new("1")}})
	put(map[string]*types.Item{"id": {S: new("2")}})

	for _, id := range []string{"1", "2"} {
		_, err := table.Update(&types.UpdateItemInput{
			TableName:                 aws.String(table.Name),
			Key:                       map[string]*types.Item{"id": {S: new(id)}},
			UpdateExpression:          "SET seg = :s",
			ExpressionAttributeValues: map[string]*types.Item{":s": {S: new("alpha")}},
		})
		c.NoError(err)
	}

	c.Len(query("alpha"), 2)
	// The item that was already indexed keeps its entry.
	c.Len(query("other"), 1)
	c.Equal(int64(3), table.Indexes["by_seg"].count())
}

func TestGSIUpdateDropsRemovedSecondaryIndexKey(t *testing.T) {
	c := require.New(t)
	table, query := newSegIndexTable(t)

	for _, id := range []string{"1", "2"} {
		_, err := table.Put(&types.PutItemInput{
			TableName: aws.String(table.Name),
			Item:      map[string]*types.Item{"id": {S: new(id)}, "seg": {S: new("alpha")}},
		})
		c.NoError(err)
	}

	c.Len(query("alpha"), 2)

	// Simulate an update whose result no longer has the index key. This calls setItem
	// and putData directly because a top-level REMOVE is still a no-op in the update
	// path (issue #146, fixed separately).
	idx := table.Indexes["by_seg"]
	key, err := table.KeySchema.GetKey(table.AttributesDef, map[string]*types.Item{"id": {S: new("1")}})
	c.NoError(err)

	item := map[string]*types.Item{"id": {S: new("1")}}
	table.setItem(key, item)
	c.NoError(idx.putData(key, item))

	got := query("alpha")
	c.Len(got, 1)
	c.Equal("2", *got[0]["id"].S)
	c.Equal(int64(1), idx.count())

	// Writing an item that never had the index key leaves the index alone.
	c.NoError(idx.putData(key, item))
	c.Equal(int64(1), idx.count())
}

func TestGSIOrderedCacheSurvivesWritesWithoutIndexKey(t *testing.T) {
	c := require.New(t)
	table, query := newSegIndexTable(t)

	put := func(item map[string]*types.Item) {
		_, err := table.Put(&types.PutItemInput{TableName: aws.String(table.Name), Item: item})
		c.NoError(err)
	}

	put(map[string]*types.Item{"id": {S: new("1")}, "seg": {S: new("alpha")}})
	c.Len(query("alpha"), 1)

	idx := table.Indexes["by_seg"]
	c.NotNil(idx.ordered)

	// A write of an item that is not indexed keeps the ordered cache.
	put(map[string]*types.Item{"id": {S: new("2")}})
	c.NotNil(idx.ordered)

	// Changing an indexed key invalidates it.
	put(map[string]*types.Item{"id": {S: new("1")}, "seg": {S: new("beta")}})
	c.Nil(idx.ordered)
	c.Len(query("beta"), 1)
}

func TestGSIPutWithoutKeyDropsSecondaryIndexEntry(t *testing.T) {
	c := require.New(t)
	table, query := newSegIndexTable(t)

	put := func(item map[string]*types.Item) {
		_, err := table.Put(&types.PutItemInput{TableName: aws.String(table.Name), Item: item})
		c.NoError(err)
	}

	put(map[string]*types.Item{"id": {S: new("1")}, "seg": {S: new("alpha")}})
	put(map[string]*types.Item{"id": {S: new("2")}, "seg": {S: new("alpha")}})
	put(map[string]*types.Item{"id": {S: new("1")}})

	got := query("alpha")
	c.Len(got, 1)
	c.Equal("2", *got[0]["id"].S)
	c.Equal(int64(1), table.Indexes["by_seg"].count())
}

func TestMatchKey_errorsAndFilterBranches(t *testing.T) {
	c := require.New(t)

	table, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	t.Run("KeyConditionExpression_syntax_error", func(t *testing.T) {
		t.Parallel()

		req := require.New(t)

		_, _, err := table.matchKey(QueryInput{
			KeyConditionExpression: ")))",
			ExpressionAttributeValues: map[string]*types.Item{
				":id": {S: new("001")},
			},
		}, item)
		req.Error(err)
	})

	t.Run("FilterExpression_error", func(t *testing.T) {
		t.Parallel()

		req := require.New(t)

		_, _, err := table.matchKey(QueryInput{
			KeyConditionExpression: "#id = :id",
			FilterExpression:       ")))",
			Aliases: map[string]string{
				"#id": "id",
			},
			ExpressionAttributeValues: map[string]*types.Item{
				":id": {S: new("001")},
			},
		}, item)
		req.Error(err)
	})

	t.Run("ConditionExpression_error", func(t *testing.T) {
		t.Parallel()

		req := require.New(t)

		_, _, err := table.matchKey(QueryInput{
			ConditionExpression: aws.String(")))"),
			ExpressionAttributeValues: map[string]*types.Item{
				":id": {S: new("001")},
			},
		}, item)
		req.Error(err)
	})

	t.Run("Filter_skipped_when_key_unmatched", func(t *testing.T) {
		t.Parallel()

		req := require.New(t)

		exprType, matched, err := table.matchKey(QueryInput{
			KeyConditionExpression: "#id = :id",
			FilterExpression:       "#id = :id",
			Aliases: map[string]string{
				"#id": "id",
			},
			ExpressionAttributeValues: map[string]*types.Item{
				":id": {S: new("999")},
			},
		}, item)
		req.NoError(err)
		req.False(matched)
		// The filter never ran, so the item reports the key condition: it must not count
		// toward Limit (another partition sharing the search prefix, for example).
		req.Equal(interpreter.ExpressionTypeKey, exprType)
	})
}

func TestSearchData_projectionExpressionError(t *testing.T) {
	c := require.New(t)

	table := NewTable("proj_err")
	table.AttributesDef = map[string]string{"id": "S"}
	table.KeySchema = keySchema{"id", "", false}

	_, err := table.Put(&types.PutItemInput{
		TableName: aws.String("proj_err"),
		Item: map[string]*types.Item{
			"id": {S: aws.String("1")},
		},
	})
	c.NoError(err)

	_, err = table.SearchData(QueryInput{
		Scan:                 true,
		ProjectionExpression: "@@@",
	})
	c.Error(err)
}

func TestDelete_conditionalCheckFailedAndExpressionValues(t *testing.T) {
	c := require.New(t)

	table, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})

	_, err = table.Put(&types.PutItemInput{
		Item:      item,
		TableName: aws.String(table.Name),
	})
	c.NoError(err)

	t.Run("duplicate_set_values_returns_validation_exception", func(t *testing.T) {
		t.Parallel()

		req := require.New(t)

		dupA, dupB := "x", "x"
		_, derr := table.Delete(&types.DeleteItemInput{
			TableName: aws.String(table.Name),
			Key:       primaryKeyFromPokemonItem(item),
			ExpressionAttributeValues: map[string]*types.Item{
				":bad": {SS: []*string{&dupA, &dupB}},
			},
		})
		req.Error(derr)

		var apiErr types.Error
		req.True(errors.As(derr, &apiErr))
		req.Equal("ValidationException", apiErr.Code())
	})

	t.Run("failing_condition_returns_conditional_check_failed", func(t *testing.T) {
		t.Parallel()

		req := require.New(t)

		cond := "attribute_exists(nonexistent)"
		_, derr := table.Delete(&types.DeleteItemInput{
			TableName:                 aws.String(table.Name),
			Key:                       primaryKeyFromPokemonItem(item),
			ConditionExpression:       &cond,
			ExpressionAttributeValues: map[string]*types.Item{},
		})

		var checkErr *types.ConditionalCheckFailedException
		req.True(errors.As(derr, &checkErr))
	})

	t.Run("delete_missing_item_succeeds", func(t *testing.T) {
		t.Parallel()

		req := require.New(t)

		_, derr := table.Delete(&types.DeleteItemInput{
			TableName: aws.String(table.Name),
			Key: map[string]*types.Item{
				"id":   {S: aws.String("missing")},
				"name": {S: aws.String("nobody")},
			},
		})
		req.NoError(derr)
	})
}

func TestSetAttributeDefinition(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	newAttributesDef := []*types.AttributeDefinition{
		{
			AttributeName: new("name"),
			AttributeType: new("type"),
		},
	}

	c.NoError(newTable.SetAttributeDefinition(newAttributesDef))
	c.Equal(types.StringValue(newAttributesDef[0].AttributeType), newTable.AttributesDef["name"])
}

func TestFetchQueryData(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{
		ID:   "001",
		Type: "grass",
		Name: "Bulbasaur",
	})
	input := &types.PutItemInput{
		Item:      item,
		TableName: &newTable.Name,
	}
	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "002",
		Type: "grass",
		Name: "Ivysaur",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "003",
		Type: "grass",
		Name: "Venusaur",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "005",
		Type: "grass",
		Name: "Oddish",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "004",
		Type: "grass",
		Name: "Gloom",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)

	item = createPokemon(pokemon{
		ID:   "006",
		Type: "grass",
		Name: "Bellsprout",
	})
	input.Item = item
	_, err = newTable.Put(input)
	c.NoError(err)
	c.Len(newTable.Data, 6)

	index, sortedKeys, _, _ := newTable.fetchQueryData(QueryInput{
		Index: "invert",
	})

	c.NotEmpty(sortedKeys)
	c.Equal(encS("006")+encS("Bellsprout"), index.sortedRefs[0][0])
}

func TestSearchDataWithProjectionExpression(t *testing.T) {
	c := require.New(t)

	table := NewTable("proj")
	table.AttributesDef = map[string]string{"id": "S", "foo": "S"}
	table.KeySchema = keySchema{"id", "", false}

	_, err := table.Put(&types.PutItemInput{
		TableName: aws.String("proj"),
		Item: map[string]*types.Item{
			"id":  {S: aws.String("1")},
			"foo": {S: aws.String("bar")},
		},
	})
	c.NoError(err)

	items, lastKey, err := searchData(table, QueryInput{
		Scan:                 true,
		ProjectionExpression: "#f",
		Aliases:              map[string]string{"#f": "foo"},
		Limit:                1,
	})

	c.NoError(err)
	c.Len(items, 1)
	c.Len(items[0], 1)
	c.Equal("bar", *items[0]["foo"].S)
	c.Contains(lastKey, "id")
}

func TestSearchData_secondaryIndexProjectionKeysOnlyAndInclude(t *testing.T) {
	c := require.New(t)

	table := NewTable("idxproj")
	table.BillingMode = aws.String("PAY_PER_REQUEST")
	table.AttributesDef = map[string]string{"id": "S", "gsi_pk": "S", "title": "S", "extra": "S"}

	err := table.CreatePrimaryIndex(&types.CreateTableInput{
		KeySchema: []*types.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	})
	c.NoError(err)

	keysOnly := "keys-only"
	includeIdx := "include-idx"

	err = table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{
		{
			IndexName: &keysOnly,
			KeySchema: []*types.KeySchemaElement{{AttributeName: "gsi_pk", KeyType: "HASH"}},
			Projection: &types.Projection{
				ProjectionType: aws.String("KEYS_ONLY"),
			},
		},
		{
			IndexName: &includeIdx,
			KeySchema: []*types.KeySchemaElement{{AttributeName: "gsi_pk", KeyType: "HASH"}},
			Projection: &types.Projection{
				ProjectionType:   aws.String("INCLUDE"),
				NonKeyAttributes: []*string{aws.String("title")},
			},
		},
	})
	c.NoError(err)

	_, err = table.Put(&types.PutItemInput{
		TableName: aws.String("idxproj"),
		Item: map[string]*types.Item{
			"id":     {S: aws.String("1")},
			"gsi_pk": {S: aws.String("g1")},
			"title":  {S: aws.String("t1")},
			"extra":  {S: aws.String("x")},
		},
	})
	c.NoError(err)

	items, _, err := searchData(table, QueryInput{
		Index:                  keysOnly,
		KeyConditionExpression: "gsi_pk = :g",
		ExpressionAttributeValues: map[string]*types.Item{
			":g": {S: aws.String("g1")},
		},
		Limit:            10,
		ScanIndexForward: true,
	})
	c.NoError(err)
	c.Len(items, 1)
	c.Contains(items[0], "id")
	c.Contains(items[0], "gsi_pk")
	c.NotContains(items[0], "title")
	c.NotContains(items[0], "extra")

	items2, _, err := searchData(table, QueryInput{
		Index:                  includeIdx,
		KeyConditionExpression: "gsi_pk = :g",
		ExpressionAttributeValues: map[string]*types.Item{
			":g": {S: aws.String("g1")},
		},
		Limit:            10,
		ScanIndexForward: true,
	})
	c.NoError(err)
	c.Len(items2, 1)
	c.Contains(items2[0], "title")
	c.NotContains(items2[0], "extra")
}

func TestSnapshot(t *testing.T) {
	c := require.New(t)

	table, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	_, err = table.Put(&types.PutItemInput{
		TableName: aws.String(tableName),
		Item:      item,
	})
	c.NoError(err)

	snap := table.Snapshot()

	_, err = table.Delete(&types.DeleteItemInput{
		TableName: aws.String(tableName),
		Key: map[string]*types.Item{
			"id":   {S: aws.String("001")},
			"name": {S: aws.String("Bulbasaur")},
		},
	})
	c.NoError(err)

	c.Empty(table.Data)
	c.NotEmpty(snap)
}

func TestRestore(t *testing.T) {
	c := require.New(t)

	table, err := createPokemonTable()
	c.NoError(err)

	itemA := createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	_, err = table.Put(&types.PutItemInput{
		TableName: aws.String(tableName),
		Item:      itemA,
	})
	c.NoError(err)

	snap := table.Snapshot()

	itemB := createPokemon(pokemon{ID: "004", Type: "fire", Name: "Charmander"})
	_, err = table.Put(&types.PutItemInput{
		TableName: aws.String(tableName),
		Item:      itemB,
	})
	c.NoError(err)

	c.Len(table.Data, 2)

	table.Restore(snap)

	c.Len(table.Data, 1)
	c.Contains(table.Data, encS("001")+encS("Bulbasaur"))
	c.NotContains(table.Data, encS("004")+encS("Charmander"))
}

// A snapshot can be restored again after the table was written: a transaction rewinds the tables
// when it finds a second operation on an item and again when it ends (#181). What the table does
// between the two must not reach the snapshot, in the data, the sorted keys or the indexes.
func TestRestoreTwice(t *testing.T) {
	c := require.New(t)

	table, err := createPokemonTable()
	c.NoError(err)

	put := func(id, name string) {
		_, pErr := table.Put(&types.PutItemInput{
			TableName: aws.String(tableName),
			Item:      createPokemon(pokemon{ID: id, Name: name}),
		})
		c.NoError(pErr)
	}

	put("001", "Bulbasaur")

	snap := table.Snapshot()
	wantKey := encS("001") + encS("Bulbasaur")

	check := func() {
		c.Len(table.Data, 1)
		c.Contains(table.Data, wantKey)
		c.Equal([]string{wantKey}, table.SortedKeys)
		c.Len(table.Indexes["invert"].refs, 1)
		c.Len(table.Indexes["invert"].sortedKeys, 1)
	}

	put("004", "Charmander")
	table.Restore(snap)
	check()

	// the writes after the first restore are not in the snapshot
	put("007", "Squirtle")
	_, err = table.Delete(&types.DeleteItemInput{
		TableName: aws.String(tableName),
		Key:       map[string]*types.Item{"id": {S: aws.String("001")}, "name": {S: aws.String("Bulbasaur")}},
	})
	c.NoError(err)

	table.Restore(snap)
	check()

	// and the restored table writes as any other
	put("004", "Charmander")
	c.Len(table.Data, 2)
	c.Len(table.SortedKeys, 2)
}

func TestSearchData_wrongFunctionOperandCount(t *testing.T) {
	cases := []struct {
		name  string
		input QueryInput
		want  string
	}{
		{
			name:  "FilterExpressionTooFew",
			input: QueryInput{Scan: true, FilterExpression: "contains(a)"},
			want:  "Invalid FilterExpression: Incorrect number of operands for operator or function; operator or function: contains, number of operands: 1",
		},
		{
			name:  "FilterExpressionTooMany",
			input: QueryInput{Scan: true, FilterExpression: "attribute_exists(a, a)"},
			want:  "Invalid FilterExpression: Incorrect number of operands for operator or function; operator or function: attribute_exists, number of operands: 2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := require.New(t)

			newTable, err := createPokemonTable()
			c.NoError(err)

			// Empty table: no item is ever evaluated, so the count is validated up front.
			_, err = newTable.SearchData(tc.input)
			c.Error(err)

			var apiErr types.Error
			c.True(errors.As(err, &apiErr))
			c.Equal("ValidationException", apiErr.Code())
			c.Equal(tc.want, apiErr.Message())
		})
	}
}

func TestStoredItemReturnsACopyOfTheStoredItem(t *testing.T) {
	c := require.New(t)

	table, err := createPokemonTable()
	c.NoError(err)

	item := createPokemon(pokemon{ID: "001", Type: "grass", Name: "bulbasaur"})
	_, err = table.Put(&types.PutItemInput{Item: item})
	c.NoError(err)

	key := map[string]*types.Item{"id": item["id"], "name": item["name"]}

	stored := table.StoredItem(key)
	c.Equal(item, stored)

	// An update changes the stored item in place; the copy keeps the item as it was.
	name := "ivysaur"
	stored["name"] = &types.Item{S: &name}

	c.Equal("bulbasaur", *table.StoredItem(key)["name"].S)

	// A whole item resolves to the same stored item as its key.
	c.Equal(table.StoredItem(key), table.StoredItem(item))

	// Missing item and invalid key both yield nil.
	c.Nil(table.StoredItem(map[string]*types.Item{"id": {S: aws.String("absent")}, "name": item["name"]}))
	c.Nil(table.StoredItem(map[string]*types.Item{}))
}

func TestWriteIndexDeltas(t *testing.T) {
	c := require.New(t)

	table, err := createPokemonTable()
	c.NoError(err)

	// The "invert" GSI is keyed on id (hash) and name (range) and projects ALL attributes.
	bulbasaur := createPokemon(pokemon{ID: "001", Type: "grass", Name: "bulbasaur"})
	renamed := createPokemon(pokemon{ID: "001", Type: "grass", Name: "ivysaur"})
	unindexed := map[string]*types.Item{"id": bulbasaur["id"], "type": bulbasaur["type"]}

	// A new item lands in the index.
	deltas := table.WriteIndexDeltas(nil, bulbasaur)
	c.Len(deltas, 1)
	c.Equal("invert", deltas[0].Name)
	c.Equal("GSI", deltas[0].Kind)
	c.Nil(deltas[0].Before)
	c.Equal(bulbasaur, deltas[0].After)
	c.False(deltas[0].KeyChanged)

	// A deleted item leaves it.
	deltas = table.WriteIndexDeltas(bulbasaur, nil)
	c.Len(deltas, 1)
	c.Equal(bulbasaur, deltas[0].Before)
	c.Nil(deltas[0].After)
	c.False(deltas[0].KeyChanged)

	// Changing the index key is a delete of the old entry and a put of the new one.
	deltas = table.WriteIndexDeltas(bulbasaur, renamed)
	c.Len(deltas, 1)
	c.True(deltas[0].KeyChanged)

	// Changing only a projected attribute rewrites the same entry.
	renamedType := createPokemon(pokemon{ID: "001", Type: "poison", Name: "bulbasaur"})
	deltas = table.WriteIndexDeltas(bulbasaur, renamedType)
	c.Len(deltas, 1)
	c.False(deltas[0].KeyChanged)

	// Moving out of the index (the item lost a key attribute) only leaves it.
	deltas = table.WriteIndexDeltas(bulbasaur, unindexed)
	c.Len(deltas, 1)
	c.NotNil(deltas[0].Before)
	c.Nil(deltas[0].After)

	// Nothing to report without items, without indexes, or when neither side is indexed.
	c.Nil(table.WriteIndexDeltas(nil, nil))
	c.Nil(NewTable(tableName).WriteIndexDeltas(bulbasaur, renamed))
	c.Empty(table.WriteIndexDeltas(unindexed, unindexed))
}

// An index entry that does not change is not written: updating an attribute that is neither an
// index key nor projected into the index costs the index nothing.
func TestWriteIndexDeltasSkipsUnchangedProjections(t *testing.T) {
	c := require.New(t)

	table := NewTable("t")
	table.BillingMode = aws.String("PAY_PER_REQUEST")
	c.NoError(table.SetAttributeDefinition([]*types.AttributeDefinition{
		{AttributeName: aws.String("id"), AttributeType: aws.String("S")},
		{AttributeName: aws.String("type"), AttributeType: aws.String("S")},
	}))
	c.NoError(table.CreatePrimaryIndex(&types.CreateTableInput{
		KeySchema: []*types.KeySchemaElement{{AttributeName: "id", KeyType: "HASH"}},
	}))
	c.NoError(table.AddGlobalIndexes([]*types.GlobalSecondaryIndex{
		{
			IndexName:  aws.String("keys-only"),
			KeySchema:  []*types.KeySchemaElement{{AttributeName: "type", KeyType: "HASH"}},
			Projection: &types.Projection{ProjectionType: aws.String("KEYS_ONLY")},
		},
		{
			IndexName:  aws.String("include-name"),
			KeySchema:  []*types.KeySchemaElement{{AttributeName: "type", KeyType: "HASH"}},
			Projection: &types.Projection{ProjectionType: aws.String("INCLUDE"), NonKeyAttributes: []*string{aws.String("name")}},
		},
	}))

	item := func(name, other string) map[string]*types.Item {
		return map[string]*types.Item{
			"id": {S: aws.String("1")}, "type": {S: aws.String("grass")},
			"name": {S: aws.String(name)}, "other": {S: aws.String(other)},
		}
	}

	names := func(deltas []IndexWriteDelta) []string {
		var out []string
		for _, d := range deltas {
			out = append(out, d.Name)
		}

		return out
	}

	// Only a non-projected attribute changed: neither index is written.
	c.Empty(table.WriteIndexDeltas(item("a", "x"), item("a", "y")))

	// A projected attribute changed: only the index that projects it is written.
	c.Equal([]string{"include-name"}, names(table.WriteIndexDeltas(item("a", "x"), item("b", "x"))))

	// Rewriting the identical item leaves every entry unchanged.
	c.Empty(table.WriteIndexDeltas(item("a", "x"), item("a", "x")))

	// Entering an index always writes the entry.
	c.Len(table.WriteIndexDeltas(nil, item("a", "x")), 2)
}

func checkPut(t *Table, item map[string]*types.Item) error {
	_, err := t.validatedPutKey(item)

	return err
}

func checkDel(t *Table, key map[string]*types.Item) error {
	_, err := t.CheckedKeyOf(key)

	return err
}

// validatedPutKey and CheckedKeyOf run the checks Put and Delete make without a condition, so a
// batch can reject an invalid request before it applies any (#216). They never write.
func TestValidatedPutKeyAndCheckedKeyOf(t *testing.T) {
	c := require.New(t)

	newTable, err := createPokemonTable()
	c.NoError(err)

	s := func(v string) *types.Item { return &types.Item{S: &v} }
	n := "1"

	c.NoError(checkPut(newTable, map[string]*types.Item{"id": s("1"), "name": s("a")}))
	c.NoError(checkDel(newTable, map[string]*types.Item{"id": s("1"), "name": s("a")}))

	puts := map[string]map[string]*types.Item{
		"The AttributeValue for a key attribute cannot contain an empty string value. Key: id": {"id": s(""), "name": s("a")},
		"One or more parameter values were invalid: Type mismatch for key":                     {"id": {N: &n}, "name": s("a")},
		"One of the required keys was not given a value":                                       {"id": s("1")},
	}

	for msg, item := range puts {
		err = checkPut(newTable, item)
		c.Error(err, msg)
		c.Contains(err.Error(), msg)
	}

	dels := map[string]map[string]*types.Item{
		"The AttributeValue for a key attribute cannot contain an empty string value. Key: name": {"id": s("1"), "name": s("")},
		"One or more parameter values were invalid: Type mismatch for key":                       {"id": {N: &n}, "name": s("a")},
		"The number of conditions on the keys is invalid":                                        {"id": s("1")},
	}

	for msg, key := range dels {
		err = checkDel(newTable, key)
		c.Error(err, msg)
		c.Contains(err.Error(), msg)
	}

	c.Empty(newTable.Data)

	// an attribute value DynamoDB rejects
	err = checkPut(newTable, map[string]*types.Item{"id": s("1"), "name": s("a"), "ss": {SS: []*string{&n, &n}}})
	c.Error(err)
	c.Contains(err.Error(), "duplicate")

	err = checkDel(newTable, map[string]*types.Item{"id": s("1"), "name": {SS: []*string{&n, &n}}})
	c.Error(err)

	// the key of a secondary index
	idx := NewTable(tableName)
	idx.AttributesDef = map[string]string{"pk": "S", "g": "S"}
	idx.KeySchema = keySchema{"pk", "", false}
	idxName := "by-g"
	c.NoError(idx.AddGlobalIndexes([]*types.GlobalSecondaryIndex{{
		IndexName:             &idxName,
		KeySchema:             []*types.KeySchemaElement{{AttributeName: "g", KeyType: "HASH"}},
		Projection:            &types.Projection{ProjectionType: aws.String("ALL")},
		ProvisionedThroughput: &types.ProvisionedThroughput{ReadCapacityUnits: 1, WriteCapacityUnits: 1},
	}}))

	c.NoError(checkPut(idx, map[string]*types.Item{"pk": s("1"), "g": s("x")}))
	c.Error(checkPut(idx, map[string]*types.Item{"pk": s("1"), "g": {N: &n}}))
	c.Empty(idx.Data)
}

// ValidateBatchWrite checks every request of every existing table before it reports an unknown
// table, and reports the first invalid existing table by name (#216).
func TestValidateBatchWrite(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }

	pokemons, err := createPokemonTable()
	require.NoError(t, err)

	other, err := createPokemonTable()
	require.NoError(t, err)

	tables := map[string]*Table{"pokemons": pokemons, "other": other}
	lookup := func(name string) (*Table, bool) {
		table, ok := tables[name]

		return table, ok
	}

	valid := WriteRequest{Put: map[string]*types.Item{"id": s("1"), "name": s("a")}}
	validDelete := WriteRequest{Delete: map[string]*types.Item{"id": s("2"), "name": s("a")}}
	emptyKey := WriteRequest{Put: map[string]*types.Item{"id": s(""), "name": s("a")}}
	missingRange := WriteRequest{Put: map[string]*types.Item{"id": s("1")}}
	deleteMissingRange := WriteRequest{Delete: map[string]*types.Item{"id": s("1")}}

	const (
		emptyMsg   = "The AttributeValue for a key attribute cannot contain an empty string value. Key: id"
		missingMsg = "One of the required keys was not given a value"
		deleteMsg  = "The number of conditions on the keys is invalid"
		tableMsg   = "Cannot do operations on a non-existent table"
	)

	tests := []struct {
		name    string
		reqs    map[string][]WriteRequest
		code    string
		message string
	}{
		{name: "valid", reqs: map[string][]WriteRequest{"pokemons": {valid, validDelete}, "other": {valid}}},
		{
			name: "invalid put", reqs: map[string][]WriteRequest{"pokemons": {valid, emptyKey}},
			code: "ValidationException", message: emptyMsg,
		},
		{
			name: "invalid delete", reqs: map[string][]WriteRequest{"pokemons": {valid, deleteMissingRange}},
			code: "ValidationException", message: deleteMsg,
		},
		{
			name: "unknown table", reqs: map[string][]WriteRequest{"pokemons": {valid}, "zzz": {valid}},
			code: "ResourceNotFoundException", message: tableMsg,
		},
		{
			// the unknown table sorts first, but an invalid item of an existing table comes before it
			name: "invalid item and an unknown table that sorts first", reqs: map[string][]WriteRequest{
				"aaa": {valid}, "pokemons": {emptyKey},
			},
			code: "ValidationException", message: emptyMsg,
		},
		{
			// DynamoDB Local reports the first table of the request; a map has no order, so
			// the first by name is reported
			name: "two invalid tables", reqs: map[string][]WriteRequest{
				"pokemons": {emptyKey}, "other": {missingRange},
			},
			code: "ValidationException", message: missingMsg,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateBatchWrite(lookup, tt.reqs)
			if tt.code == "" {
				require.NoError(t, err)

				return
			}

			var typed types.Error

			require.ErrorAs(t, err, &typed)
			require.Equal(t, tt.code, typed.Code())
			require.Contains(t, typed.Message(), tt.message)
		})
	}

	require.Empty(t, pokemons.Data)
	require.Empty(t, other.Data)
}

// A batch write that names one key twice is rejected whatever the requests are (#235), with
// DynamoDB Local's order: each request is validated first, then checked against the keys
// before it, so the first invalid request or duplicate in the request order wins. Keys are
// compared as the table stores them, so only the key attributes count and equal numbers match.
func TestValidateBatchWriteDuplicateKeys(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	n := func(v string) *types.Item { return &types.Item{N: &v} }

	pokemons, err := createPokemonTable()
	require.NoError(t, err)

	other, err := createPokemonTable()
	require.NoError(t, err)

	numbers := NewTable("numbers")
	numbers.AttributesDef = map[string]string{"id": "N"}
	numbers.KeySchema = keySchema{"id", "", false}

	tables := map[string]*Table{"pokemons": pokemons, "other": other, "numbers": numbers}
	lookup := func(name string) (*Table, bool) {
		table, ok := tables[name]

		return table, ok
	}

	item := func(id, name string, extra ...string) map[string]*types.Item {
		m := map[string]*types.Item{"id": s(id), "name": s(name)}
		for i := 0; i+1 < len(extra); i += 2 {
			m[extra[i]] = s(extra[i+1])
		}

		return m
	}
	put := func(m map[string]*types.Item) WriteRequest { return WriteRequest{Put: m} }
	del := func(m map[string]*types.Item) WriteRequest { return WriteRequest{Delete: m} }

	const (
		dupMsg     = "Provided list of item keys contains duplicates"
		emptyMsg   = "The AttributeValue for a key attribute cannot contain an empty string value. Key: id"
		deleteMsg  = "The number of conditions on the keys is invalid"
		tableMsg   = "Cannot do operations on a non-existent table"
		missingMsg = "One of the required keys was not given a value"
	)

	tests := []struct {
		name    string
		reqs    map[string][]WriteRequest
		message string
	}{
		{"two puts", map[string][]WriteRequest{"pokemons": {put(item("1", "a")), put(item("1", "a"))}}, dupMsg},
		{"put then delete", map[string][]WriteRequest{"pokemons": {put(item("1", "a")), del(item("1", "a"))}}, dupMsg},
		{"delete then put", map[string][]WriteRequest{"pokemons": {del(item("1", "a")), put(item("1", "a"))}}, dupMsg},
		{"two deletes", map[string][]WriteRequest{"pokemons": {del(item("1", "a")), del(item("1", "a"))}}, dupMsg},
		{"non-key attributes do not matter", map[string][]WriteRequest{
			"pokemons": {put(item("1", "a", "x", "1")), put(item("1", "a", "x", "2"))},
		}, dupMsg},
		{"not the first request", map[string][]WriteRequest{
			"pokemons": {put(item("1", "a")), put(item("2", "a")), put(item("3", "a")), put(item("2", "a"))},
		}, dupMsg},
		{"equal numbers", map[string][]WriteRequest{
			"numbers": {put(map[string]*types.Item{"id": n("1")}), put(map[string]*types.Item{"id": n("1.0")})},
		}, dupMsg},
		{"different keys", map[string][]WriteRequest{"pokemons": {put(item("1", "a")), put(item("1", "b")), put(item("2", "a"))}}, ""},
		{"same key in two tables", map[string][]WriteRequest{"pokemons": {put(item("1", "a"))}, "other": {put(item("1", "a"))}}, ""},
		{"different numbers", map[string][]WriteRequest{
			"numbers": {put(map[string]*types.Item{"id": n("1")}), put(map[string]*types.Item{"id": n("2")})},
		}, ""},
		// each request is validated before it is compared with the earlier ones
		{"invalid before duplicate", map[string][]WriteRequest{
			"pokemons": {put(item("", "a")), put(item("1", "a")), put(item("1", "a"))},
		}, emptyMsg},
		{"invalid duplicate request", map[string][]WriteRequest{
			"pokemons": {put(item("", "a")), put(item("", "a"))},
		}, emptyMsg},
		{"duplicate before invalid", map[string][]WriteRequest{
			"pokemons": {put(item("1", "a")), put(item("1", "a")), put(item("", "a"))},
		}, dupMsg},
		{"invalid delete of a duplicate key", map[string][]WriteRequest{
			"pokemons": {put(item("1", "a")), del(item("1", "a", "x", "1"))},
		}, deleteMsg},
		{"missing range key", map[string][]WriteRequest{
			"pokemons": {put(map[string]*types.Item{"id": s("1")}), put(map[string]*types.Item{"id": s("1")})},
		}, missingMsg},
		// a duplicate in a table that exists comes before the unknown table, which is reported last
		{"duplicate and unknown table", map[string][]WriteRequest{
			"aaa": {put(item("1", "a"))}, "pokemons": {put(item("1", "a")), put(item("1", "a"))},
		}, dupMsg},
		{"duplicates in an unknown table", map[string][]WriteRequest{"aaa": {put(item("1", "a")), put(item("1", "a"))}}, tableMsg},
		// the table names order the tables, as for any other invalid request
		{"duplicates in two tables", map[string][]WriteRequest{
			"pokemons": {put(item("1", "a")), put(item("1", "a"))}, "other": {put(item("", "a"))},
		}, emptyMsg},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateBatchWrite(lookup, tt.reqs)
			if tt.message == "" {
				require.NoError(t, err)

				return
			}

			var typed types.Error

			require.ErrorAs(t, err, &typed)
			require.Contains(t, typed.Message(), tt.message)

			if tt.message == dupMsg {
				require.Equal(t, "ValidationException", typed.Code())
				require.Contains(t, typed.Message(), " | table: ")
			}
		})
	}
}

// DynamoDB rejects a batch write with no tables, and a table with no requests, before it looks at
// any request.
func TestValidateBatchWriteEmptyRequests(t *testing.T) {
	pokemons, err := createPokemonTable()
	require.NoError(t, err)

	lookup := func(name string) (*Table, bool) { return pokemons, name == "pokemons" }
	dup := WriteRequest{Put: map[string]*types.Item{"id": {S: new("1")}, "name": {S: new("a")}}}

	tests := []struct {
		name    string
		reqs    map[string][]WriteRequest
		message string
	}{
		{"no tables", map[string][]WriteRequest{}, "BatchWriteItem cannot have a null or no requests set"},
		{"nil tables", nil, "BatchWriteItem cannot have a null or no requests set"},
		{"no requests", map[string][]WriteRequest{"pokemons": {}}, "The batch write request list for a table cannot be null or empty: pokemons"},
		{"no requests in an unknown table", map[string][]WriteRequest{"zzz": nil}, "The batch write request list for a table cannot be null or empty: zzz"},
		{"before a duplicate", map[string][]WriteRequest{"pokemons": {dup, dup}, "zzz": {}}, "The batch write request list for a table cannot be null or empty: zzz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var typed types.Error

			require.ErrorAs(t, ValidateBatchWrite(lookup, tt.reqs), &typed)
			require.Equal(t, "ValidationException", typed.Code())
			require.Contains(t, typed.Message(), tt.message)
		})
	}
}

// The error of a duplicate names its table and the position of the second request, never a key.
func TestValidateBatchWriteDuplicateDetail(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }

	pokemons, err := createPokemonTable()
	require.NoError(t, err)

	lookup := func(string) (*Table, bool) { return pokemons, true }
	item := func(id string) map[string]*types.Item { return map[string]*types.Item{"id": s(id), "name": s("n")} }

	err = ValidateBatchWrite(lookup, map[string][]WriteRequest{
		"pokemons": {{Put: item("secret")}, {Put: item("b")}, {Delete: item("secret")}},
	})

	var typed types.Error

	require.ErrorAs(t, err, &typed)
	require.True(t, strings.HasSuffix(typed.Message(), " | table: "+pokemons.Name+"; request: 2"), typed.Message())
	require.NotContains(t, typed.Message(), "secret")
}

// A put with an empty Item, a delete with an empty Key and a request that sets neither are
// rejected before any request is applied (#309), with DynamoDB Local's texts and order. A request
// with neither Put nor Delete is a missing Item or Key on the wire: Local reports it in the same
// pass as the numbers, in request order, ahead of every other check of the batch. An empty Item
// or Key is reported at its position among the checks of the requests of its table, after the
// numbers.
func TestValidateBatchWriteEmptyItemOrKey(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }

	pokemons, err := createPokemonTable()
	require.NoError(t, err)

	lookup := func(name string) (*Table, bool) { return pokemons, name == "pokemons" }

	valid := WriteRequest{Put: map[string]*types.Item{"id": s("1"), "name": s("a")}}
	emptyPut := WriteRequest{Put: map[string]*types.Item{}}
	emptyDelete := WriteRequest{Delete: map[string]*types.Item{}}
	neither := WriteRequest{}
	emptyKey := WriteRequest{Put: map[string]*types.Item{"id": s(""), "name": s("a")}}
	badNumber := WriteRequest{Put: map[string]*types.Item{
		"id": s("2"), "name": s("a"), "n": {N: new("1e1000")},
	}}

	const (
		putMsg      = "Item to put in PutItem cannot be null"
		deleteMsg   = "The number of conditions on the keys is invalid"
		nullMsg     = "The supplied Item contains a null AttributeValue"
		emptyKeyMsg = "The AttributeValue for a key attribute cannot contain an empty string value. Key: id"
		numberMsg   = "Number overflow. Attempting to store a number with magnitude larger than supported range"
		dupMsg      = "Provided list of item keys contains duplicates"
		tableMsg    = "Cannot do operations on a non-existent table"
	)

	tests := []struct {
		name    string
		reqs    map[string][]WriteRequest
		message string
	}{
		{"empty put", map[string][]WriteRequest{"pokemons": {valid, emptyPut}}, putMsg},
		{"empty put first", map[string][]WriteRequest{"pokemons": {emptyPut, valid}}, putMsg},
		{"empty delete", map[string][]WriteRequest{"pokemons": {valid, emptyDelete}}, deleteMsg},
		{"neither", map[string][]WriteRequest{"pokemons": {valid, neither}}, nullMsg},
		{"neither alone", map[string][]WriteRequest{"pokemons": {neither}}, nullMsg},
		{"empty put then an invalid key", map[string][]WriteRequest{"pokemons": {emptyPut, emptyKey}}, putMsg},
		{"invalid key then an empty put", map[string][]WriteRequest{"pokemons": {emptyKey, emptyPut}}, emptyKeyMsg},
		{"empty put then a duplicate", map[string][]WriteRequest{"pokemons": {valid, emptyPut, valid}}, putMsg},
		{"duplicate then an empty put", map[string][]WriteRequest{"pokemons": {valid, valid, emptyPut}}, dupMsg},
		{"empty delete then a duplicate", map[string][]WriteRequest{"pokemons": {valid, emptyDelete, valid}}, deleteMsg},
		{"duplicate then an empty delete", map[string][]WriteRequest{"pokemons": {valid, valid, emptyDelete}}, dupMsg},
		{"neither then a duplicate", map[string][]WriteRequest{"pokemons": {valid, valid, neither}}, nullMsg},
		{"neither then an invalid key", map[string][]WriteRequest{"pokemons": {neither, emptyKey}}, nullMsg},
		{"invalid key then neither", map[string][]WriteRequest{"pokemons": {emptyKey, neither}}, nullMsg},
		{"empty put then a bad number", map[string][]WriteRequest{"pokemons": {emptyPut, badNumber}}, numberMsg},
		{"bad number then an empty put", map[string][]WriteRequest{"pokemons": {badNumber, emptyPut}}, numberMsg},
		{"neither then a bad number", map[string][]WriteRequest{"pokemons": {neither, badNumber}}, nullMsg},
		{"bad number then neither", map[string][]WriteRequest{"pokemons": {badNumber, neither}}, numberMsg},
		{"neither and an unknown table", map[string][]WriteRequest{"pokemons": {neither}, "zzz": {valid}}, nullMsg},
		{"empty put and an unknown table", map[string][]WriteRequest{"pokemons": {emptyPut}, "aaa": {valid}}, putMsg},
		{"unknown table only", map[string][]WriteRequest{"zzz": {valid}}, tableMsg},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var typed types.Error

			require.ErrorAs(t, ValidateBatchWrite(lookup, tt.reqs), &typed)
			require.Contains(t, typed.Message(), tt.message)

			if tt.message != tableMsg {
				require.Equal(t, "ValidationException", typed.Code())
			}
		})
	}

	require.Empty(t, pokemons.Data)
}
