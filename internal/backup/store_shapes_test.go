package backup

import (
	"errors"
	"fmt"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

func TestObjectMissingShapes(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"gcs object", fmt.Errorf("x: %w", storage.ErrObjectNotExist), true},
		{"gcs bucket", fmt.Errorf("x: %w", storage.ErrBucketNotExist), false},
		{"azure blob", &azcore.ResponseError{ErrorCode: "BlobNotFound", StatusCode: 404}, true},
		{"azure container", &azcore.ResponseError{ErrorCode: "ContainerNotFound", StatusCode: 404}, false},
		{"azure auth", &azcore.ResponseError{ErrorCode: "AuthenticationFailed", StatusCode: 403}, false},
		{"azure bare 404", &azcore.ResponseError{StatusCode: 404}, false},
		{"azure no such host", errors.New("dial tcp: lookup acct.blob.core.windows.net: no such host"), false},
	} {
		if got := objectMissing(c.err); got != c.want {
			t.Errorf("%s: objectMissing = %v, want %v", c.name, got, c.want)
		}
	}
}
