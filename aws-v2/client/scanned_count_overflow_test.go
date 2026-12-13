package client

import (
	"math"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/internal/frontend"
)

// The SDK's Count and ScannedCount are int32, so aws-v2/client answers a page that has more items
// than that with an error, as it always did. The engine does not know the limit: Query and Scan
// check it in the function that maps their page. A page of that size cannot be built in a test, so
// the check is pinned on its own; server has no such check.
func TestScannedCountOverflowIsAnAwsV2Error(t *testing.T) {
	require.NoError(t, scannedCountOverflow(0))
	require.NoError(t, scannedCountOverflow(math.MaxInt32))

	err := scannedCountOverflow(math.MaxInt32 + 1)
	require.EqualError(t, err, "api error ValidationException: Result count exceeds maximum allowed value")

	apiErr, ok := err.(smithy.APIError) //nolint:errorlint // the error is the value itself, not a wrapped one
	require.True(t, ok)
	require.Equal(t, "ValidationException", apiErr.ErrorCode())
	require.Equal(t, "Result count exceeds maximum allowed value", apiErr.ErrorMessage())
}

// queryPage and scanPage are what Query and Scan map their page with: an overflowing page answers
// the error and no output.
func TestQueryAndScanPagesAnswerTheOverflowAndNoOutput(t *testing.T) {
	const want = "api error ValidationException: Result count exceeds maximum allowed value"

	res := frontend.SearchResult{ScannedCount: math.MaxInt32 + 1}

	queryOut, err := queryPage(res, false)
	require.Nil(t, queryOut)
	require.EqualError(t, err, want)

	scanOut, err := scanPage(res, false)
	require.Nil(t, scanOut)
	require.EqualError(t, err, want)
}
