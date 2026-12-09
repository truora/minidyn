package core

import (
	"sort"
	"strconv"
)

// maxListTablesLimit is the largest Limit ListTables accepts.
const maxListTablesLimit = 100

// ListTableNames returns one ListTables page: the table names sorted by byte
// order that come after exclusiveStart, at most limit of them (all when limit
// is nil), and the last returned name when more tables remain. A start name is checked as a table
// name is, after the limit (#342): DynamoDB Local rejects an empty one, which is not the same as
// none.
func ListTableNames(tables map[string]*Table, exclusiveStart *string, limit *int32) ([]string, *string, error) {
	if limit != nil && *limit < 1 {
		return nil, nil, validationError("Limit must be greater than or equal to 1", "limit", strconv.FormatInt(int64(*limit), 10))
	}

	if limit != nil && *limit > maxListTablesLimit {
		return nil, nil, validationError("Limit in ListTables must be <= 100", "limit", strconv.FormatInt(int64(*limit), 10))
	}

	if exclusiveStart != nil {
		if err := ValidateTableName(*exclusiveStart); err != nil {
			return nil, nil, err
		}
	}

	names := make([]string, 0, len(tables))

	for name := range tables {
		if exclusiveStart == nil || name > *exclusiveStart {
			names = append(names, name)
		}
	}

	sort.Strings(names)

	if limit == nil || len(names) <= int(*limit) {
		return names, nil, nil
	}

	names = names[:*limit]
	last := names[len(names)-1]

	return names, &last, nil
}
