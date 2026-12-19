package handler

import (
	"context"
	"encoding/xml"
	"net/http"
	"testing"

	"github.com/nspcc-dev/neofs-s3-gw/api/data"
	"github.com/nspcc-dev/neofs-s3-gw/api/layer"
	"github.com/nspcc-dev/neofs-s3-gw/api/s3errors"
	"github.com/stretchr/testify/require"
)

type deleteCORSErrorLayer struct {
	layer.Client
	err error
}

func (l *deleteCORSErrorLayer) DeleteBucketCORS(context.Context, *data.BucketInfo) error {
	return l.err
}

func TestDeleteBucketCorsErrorStopsAfterErrorResponse(t *testing.T) {
	tc := prepareHandlerContext(t)
	bktName := "bucket-cors-delete-error"
	createTestBucket(tc, bktName)

	h := *tc.Handler()
	h.obj = &deleteCORSErrorLayer{
		Client: tc.Layer(),
		err:    s3errors.GetAPIError(s3errors.ErrAccessDenied),
	}

	w, r := prepareTestRequest(tc, bktName, "", nil)
	spy := &writeHeaderSpy{ResponseRecorder: w}

	h.DeleteBucketCorsHandler(spy, r)

	require.Equal(t, []int{http.StatusForbidden}, spy.statuses)

	var resp struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
	}
	readResponse(t, spy.ResponseRecorder, http.StatusForbidden, &resp)
	require.Equal(t, "AccessDenied", resp.Code)
}
