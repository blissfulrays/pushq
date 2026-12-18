// Test-only module: the fallback end-to-end scenarios with the S3 store. It
// exists so that neither published module depends on the other (the core
// module stays stdlib-only, s3store never imports pushq). Never tagged.
module github.com/blissfulrays/pushq/sdks/go/internal/e2es3

go 1.24

replace (
	github.com/blissfulrays/pushq/sdks/go => ../..
	github.com/blissfulrays/pushq/sdks/go/s3store => ../../s3store
)

require (
	github.com/aws/aws-sdk-go-v2 v1.48.2
	github.com/aws/aws-sdk-go-v2/service/s3 v1.117.0
	github.com/blissfulrays/pushq/sdks/go v0.0.0
	github.com/blissfulrays/pushq/sdks/go/s3store v0.0.0
)

require (
	github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream v1.7.29 // indirect
	github.com/aws/aws-sdk-go-v2/config v1.33.23 // indirect
	github.com/aws/aws-sdk-go-v2/credentials v1.21.5 // indirect
	github.com/aws/aws-sdk-go-v2/feature/ec2/imds v1.20.11 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.14 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.14 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.14 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.27 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/checksum v1.11.15 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.14 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/s3shared v1.20.14 // indirect
	github.com/aws/aws-sdk-go-v2/service/signin v1.14.2 // indirect
	github.com/aws/aws-sdk-go-v2/service/sso v1.39.7 // indirect
	github.com/aws/aws-sdk-go-v2/service/ssooidc v1.44.7 // indirect
	github.com/aws/aws-sdk-go-v2/service/sts v1.53.2 // indirect
	github.com/aws/smithy-go v1.28.11 // indirect
)
