package sdkmap

// The unit tests of this package live in package sdkmap_test and call these helpers by their
// exported names. The names exist in the test build only: the package itself, and so its users, see
// the helpers unexported (step 3 of #456 took them out of its API).
var (
	ToSDKItem                  = toSDKItem
	ToSDKStringSlice           = toSDKStringSlice
	FromSDKProjection          = fromSDKProjection
	FromSDKCreateGSI           = fromSDKCreateGSI
	FromSDKDeleteGSI           = fromSDKDeleteGSI
	FromSDKUpdateGSI           = fromSDKUpdateGSI
	FromSDKStringSlice         = fromSDKStringSlice
	ToSDKAttributeDefinitions  = toSDKAttributeDefinitions
	ToSDKBillingModeSummary    = toSDKBillingModeSummary
	ToSDKTableThroughput       = toSDKTableThroughput
	ToSDKProvisionedThroughput = toSDKProvisionedThroughput
	ToSDKOnDemandThroughput    = toSDKOnDemandThroughput
	ToSDKProjection            = toSDKProjection
)
