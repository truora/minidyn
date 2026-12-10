// Package importguard holds a test, and no code, that keeps the AWS SDK client out of the packages
// that must not depend on it.
//
// server (and with it the wasm build) and internal/sdkmap use the SDK's shapes, the package
// github.com/aws/aws-sdk-go-v2/service/dynamodb/types, but never its client, the package
// github.com/aws/aws-sdk-go-v2/service/dynamodb: that is the dependency of aws-v2/client alone.
// Only a convention kept it true until the test of this package.
package importguard
