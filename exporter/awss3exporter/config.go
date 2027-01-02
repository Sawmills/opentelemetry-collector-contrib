// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awss3exporter // import "github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter"

import (
	"errors"
	"fmt"
	"time"

	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.uber.org/multierr"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/awss3exporter/internal/upload"
	awss3marshaler "github.com/open-telemetry/opentelemetry-collector-contrib/pkg/awss3marshaler"
)

const (
	DefaultRetryMode        = "standard"
	DefaultRetryMaxAttempts = 3
	DefaultRetryMaxBackoff  = 20 * time.Second

	// defaultMaxFileSizeBytes is the uncompressed size threshold at which the
	// jsonBatchingMarshaler flushes its buffer to S3.  256 MiB targets
	// fewer / larger S3 objects, matching the old sawmills-collector fork default.
	defaultMaxFileSizeBytes = 256 * 1024 * 1024
	// defaultRouteMaxFolders is the default route_by_attribute folder cap.
	defaultRouteMaxFolders = 200
)

// S3UploaderConfig contains aws s3 uploader related config to controls things
// like bucket, prefix, batching, connections, retries, etc.
type S3UploaderConfig struct {
	AccessKey configopaque.String `mapstructure:"access_key"`
	SecretKey configopaque.String `mapstructure:"secret_key"`

	Region string `mapstructure:"region"`
	// S3Bucket is the bucket name to be uploaded to.
	S3Bucket string `mapstructure:"s3_bucket"`
	// S3BasePrefix is the root key (directory) prefix used to write the file.
	S3BasePrefix string `mapstructure:"s3_base_prefix"`
	// S3Prefix is the key (directory) prefix to write to inside the bucket. Appended to S3BasePrefix if provided.
	S3Prefix string `mapstructure:"s3_prefix"`
	// S3Partition is the legacy partition selector used by generated configs.
	S3Partition string `mapstructure:"s3_partition"`
	// S3PartitionFormat is used to provide the rollup on how data is written. Uses [strftime](https://www.man7.org/linux/man-pages/man3/strftime.3.html) formatting.
	S3PartitionFormat string `mapstructure:"s3_partition_format"`
	// S3PartitionTimezone is used to provide timezone for partition time. Defaults to Local timezone.
	S3PartitionTimezone string `mapstructure:"s3_partition_timezone"`
	// FilePrefix is the filename prefix used for the file to avoid any potential collisions.
	FilePrefix string `mapstructure:"file_prefix"`
	// Endpoint is the URL used for communicated with S3.
	Endpoint string `mapstructure:"endpoint"`
	// RoleArn is the role policy to use when interacting with S3
	RoleArn string `mapstructure:"role_arn"`
	// AccessKeyID is the legacy static AWS access key used by generated configs.
	AccessKeyID string `mapstructure:"access_key_id"`
	// SecretAccessKey is the legacy static AWS secret used by generated configs.
	SecretAccessKey string `mapstructure:"secret_access_key"`
	// ServerSideEncryption is the legacy SSE setting used by generated configs.
	ServerSideEncryption string `mapstructure:"server_side_encryption"`
	// S3KeyTemplate is the legacy key template used by datadog JSON configs.
	S3KeyTemplate string `mapstructure:"s3_key_template"`
	// S3ForcePathStyle sets the value for force path style.
	S3ForcePathStyle bool `mapstructure:"s3_force_path_style"`
	// DisableSLL forces communication to happen via HTTP instead of HTTPS.
	DisableSSL bool `mapstructure:"disable_ssl"`
	// ACL is the canned ACL to use when uploading objects.
	ACL string `mapstructure:"acl"`

	StorageClass string `mapstructure:"storage_class"`
	// Compression sets the algorithm used to process the payload
	// before uploading to S3.
	// Valid values are: `gzip`, `zstd`, or no value set.
	Compression configcompression.Type `mapstructure:"compression"`

	// RetryMode specifies the retry mode for S3 client, default is "standard".
	// Valid values are: "standard", "adaptive", or "nop".
	// "nop" will disable retry by setting the retryer to aws.NopRetryer.
	RetryMode string `mapstructure:"retry_mode"`
	// RetryMaxAttempts specifies the maximum number of attempts for S3 client.
	// Default is 3 (SDK default).
	RetryMaxAttempts int `mapstructure:"retry_max_attempts"`
	// RetryMaxBackoff specifies the maximum backoff delay for S3 client.
	// Default is 20 seconds (SDK default).
	RetryMaxBackoff time.Duration `mapstructure:"retry_max_backoff"`

	// UniqueKeyFuncName specifies a function to use for generating a unique string as part of the S3 key.
	// If unspecified, a default function will be used that generates a random string.
	// Valid values are: "uuidv7"
	UniqueKeyFuncName string `mapstructure:"unique_key_func_name"`
}

type MarshalerType = awss3marshaler.MarshalerType

const (
	OtlpProtobuf = awss3marshaler.OtlpProtobuf
	OtlpJSON     = awss3marshaler.OtlpJSON
	SumoIC       = awss3marshaler.SumoIC
	Body         = awss3marshaler.Body
)

// ResourceAttrsToS3 defines the mapping of S3 uploading configuration values to resource attribute values.
type ResourceAttrsToS3 struct {
	// S3Bucket indicates the mapping of the bucket name used for uploading to a specific resource attribute value.
	S3Bucket string `mapstructure:"s3_bucket"`
	// S3Prefix indicates the mapping of the key (directory) prefix used for writing into the bucket to a specific resource attribute value.
	S3Prefix string `mapstructure:"s3_prefix"`
	// prevent unkeyed literal initialization
	_ struct{}
}

// RouteByAttribute routes logs into a folder per value of an attribute.
type RouteByAttribute struct {
	// Attribute is looked up on each log record first, then on its resource,
	// as a flat key or as a dotted path into map values.
	// Each value becomes a hive-style folder under s3uploader.s3_prefix; records
	// without it go to the __default__ folder. Logs only.
	Attribute string `mapstructure:"attribute"`
	// MaxFolders caps the number of distinct values that get their own folder
	// (default 200). Values seen after the cap is reached go to the
	// __default__ folder.
	MaxFolders int `mapstructure:"max_folders"`
	// prevent unkeyed literal initialization
	_ struct{}
}

// Config contains the main configuration options for the s3 exporter
type Config struct {
	// ArchiveRecovery retains one encoded archive in memory until upload succeeds.
	ArchiveRecovery bool                      `mapstructure:"archive_recovery"`
	BackOffConfig   configretry.BackOffConfig `mapstructure:"retry_on_failure"`

	QueueSettings   configoptional.Optional[exporterhelper.QueueBatchConfig] `mapstructure:"sending_queue"`
	TimeoutSettings exporterhelper.TimeoutConfig                             `mapstructure:",squash"` // squash ensures fields are correctly decoded in embedded struct.
	S3Uploader      S3UploaderConfig                                         `mapstructure:"s3uploader"`
	MarshalerName   MarshalerType                                            `mapstructure:"marshaler"`

	// Encoding to apply. If present, overrides the marshaler configuration option.
	Encoding              *component.ID     `mapstructure:"encoding"`
	EncodingFileExtension string            `mapstructure:"encoding_file_extension"`
	ResourceAttrsToS3     ResourceAttrsToS3 `mapstructure:"resource_attrs_to_s3"`
	RouteByAttribute      RouteByAttribute  `mapstructure:"route_by_attribute"`

	// MaxFileSizeBytes sets the uncompressed size threshold at which the
	// jsonBatchingMarshaler flushes its buffer to S3. When > 0 and
	// MarshalerName is OtlpJSON, the batching marshaler is used instead
	// of the default pass-through marshaler.
	MaxFileSizeBytes int `mapstructure:"max_file_size_bytes"`
}

func (c *Config) normalizedS3PartitionFormat() string {
	defaultFormat := "year=%Y/month=%m/day=%d/hour=%H"

	// When the user explicitly sets s3_partition_format (i.e. to something
	// other than the factory default), it always wins — even when
	// s3_partition is also set.
	if c.S3Uploader.S3PartitionFormat != "" && c.S3Uploader.S3PartitionFormat != defaultFormat {
		return c.S3Uploader.S3PartitionFormat
	}

	// Legacy s3_partition maps to a well-known format.
	switch c.S3Uploader.S3Partition {
	case "hour":
		return "year=%Y/month=%m/day=%d/hour=%H"
	case "minute":
		return "year=%Y/month=%m/day=%d/hour=%H/minute=%M"
	}

	if c.S3Uploader.S3PartitionFormat != "" {
		return c.S3Uploader.S3PartitionFormat
	}

	return defaultFormat
}

func (c *Config) Validate() error {
	var errs error
	if c.RouteByAttribute.Attribute != "" && c.ResourceAttrsToS3.S3Prefix != "" {
		errs = multierr.Append(errs, errors.New("route_by_attribute cannot be combined with resource_attrs_to_s3.s3_prefix"))
	}
	if c.RouteByAttribute.Attribute != "" && c.ResourceAttrsToS3.S3Bucket != "" {
		errs = multierr.Append(errs, errors.New("route_by_attribute cannot be combined with resource_attrs_to_s3.s3_bucket"))
	}
	if c.RouteByAttribute.MaxFolders < 0 {
		errs = multierr.Append(errs, errors.New("route_by_attribute.max_folders must not be negative"))
	}
	if c.RouteByAttribute.Attribute != "" && c.ArchiveRecovery {
		errs = multierr.Append(errs, errors.New("route_by_attribute cannot be combined with archive_recovery"))
	}
	if c.ArchiveRecovery && c.TimeoutSettings.Timeout <= 0 {
		errs = multierr.Append(errs, errors.New("archive_recovery requires a positive timeout"))
	}
	if c.ArchiveRecovery {
		q := c.QueueSettings.Get()
		if !c.QueueSettings.HasValue() || q == nil || q.WaitForResult || q.BlockOnOverflow || q.StorageID != nil {
			errs = multierr.Append(errs, errors.New("archive_recovery requires an enabled in-memory sending_queue with wait_for_result and block_on_overflow disabled"))
		}
	}

	validStorageClasses := make(map[s3types.StorageClass]bool)
	for _, sc := range s3types.StorageClassStandard.Values() {
		validStorageClasses[sc] = true
	}

	validACLs := make(map[s3types.ObjectCannedACL]bool)
	for _, acl := range s3types.ObjectCannedACLPrivate.Values() {
		validACLs[acl] = true
	}

	validUniqueKeyFuncs := map[string]bool{
		"uuidv7": true,
	}

	if c.S3Uploader.Region == "" {
		errs = multierr.Append(errs, errors.New("region is required"))
	}
	if c.S3Uploader.S3Bucket == "" && c.S3Uploader.Endpoint == "" {
		errs = multierr.Append(errs, errors.New("bucket or endpoint is required"))
	}
	if c.S3Uploader.S3Partition != "" && c.S3Uploader.S3Partition != "hour" && c.S3Uploader.S3Partition != "minute" {
		errs = multierr.Append(errs, errors.New("invalid s3_partition"))
	}
	if (c.S3Uploader.AccessKeyID == "") != (c.S3Uploader.SecretAccessKey == "") {
		errs = multierr.Append(errs, errors.New("access_key_id and secret_access_key must be set together"))
	}
	if c.S3Uploader.S3KeyTemplate != "" {
		tmpl, err := upload.ParseLegacyTemplateForValidation(c.S3Uploader.S3KeyTemplate)
		if err != nil {
			errs = multierr.Append(errs, fmt.Errorf("invalid s3_key_template: %w", err))
		} else if err := upload.ValidateLegacyTemplateForValidation(tmpl); err != nil {
			errs = multierr.Append(errs, fmt.Errorf("invalid s3_key_template: %w", err))
		}
	}

	if !validStorageClasses[s3types.StorageClass(c.S3Uploader.StorageClass)] {
		errs = multierr.Append(errs, errors.New("invalid StorageClass"))
	}

	if c.S3Uploader.ACL != "" && !validACLs[s3types.ObjectCannedACL(c.S3Uploader.ACL)] {
		errs = multierr.Append(errs, errors.New("invalid ACL"))
	}

	compression := c.S3Uploader.Compression
	if compression.IsCompressed() {
		if compression != configcompression.TypeGzip && compression != configcompression.TypeZstd {
			errs = multierr.Append(errs, errors.New("unknown compression type"))
		}
	}

	if c.S3Uploader.RetryMode != "nop" && c.S3Uploader.RetryMode != "standard" && c.S3Uploader.RetryMode != "adaptive" {
		errs = multierr.Append(errs, errors.New("invalid retry mode, must be either 'standard', 'adaptive' or 'nop'"))
	}

	if c.S3Uploader.UniqueKeyFuncName != "" && !validUniqueKeyFuncs[c.S3Uploader.UniqueKeyFuncName] {
		errs = multierr.Append(errs, errors.New("invalid UniqueKeyFuncName"))
	}

	if (c.S3Uploader.AccessKey == "") != (c.S3Uploader.SecretKey == "") {
		errs = multierr.Append(errs, errors.New("both access_key and secret_key must either be set together or left empty"))
	} else if c.S3Uploader.AccessKey != "" && c.S3Uploader.RoleArn != "" {
		errs = multierr.Append(errs, errors.New("cannot use both static credentials (access_key/secret_key) and role_arn"))
	}
	return errs
}
