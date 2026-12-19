package handler

import (
	"context"
	"encoding/xml"
	"net/http"
	"testing"

	"github.com/nspcc-dev/neofs-s3-gw/api"
	"github.com/nspcc-dev/neofs-s3-gw/api/data"
	"github.com/nspcc-dev/neofs-s3-gw/api/layer"
	"github.com/stretchr/testify/require"
)

type putSettingsSpyLayer struct {
	layer.Client
	calls int
}

func (l *putSettingsSpyLayer) PutBucketSettings(ctx context.Context, p *layer.PutSettingsParams) error {
	l.calls++
	return l.Client.PutBucketSettings(ctx, p)
}

func TestBucketOwnershipControlsOwnerMismatch(t *testing.T) {
	tc := prepareHandlerContext(t)
	bktName := "bucket-ownership-mismatch"
	bktInfo := createTestBucket(tc, bktName)

	settings := *bktInfo.Settings
	settings.BucketOwner = data.BucketOwnerObjectWriter
	require.NoError(t, tc.Layer().PutBucketSettings(tc.Context(), &layer.PutSettingsParams{
		BktInfo:  bktInfo,
		Settings: &settings,
	}))

	tests := []struct {
		name string
		body any
		call func(h *handler, w http.ResponseWriter, r *http.Request)
	}{
		{
			name: "put",
			body: &putBucketOwnershipControlsParams{
				Rules: []objectOwnershipRules{{ObjectOwnership: amzBucketOwnerEnforced}},
			},
			call: (*handler).PutBucketOwnershipControlsHandler,
		},
		{
			name: "get",
			call: (*handler).GetBucketOwnershipControlsHandler,
		},
		{
			name: "delete",
			call: (*handler).DeleteBucketOwnershipControlsHandler,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			layerSpy := &putSettingsSpyLayer{Client: tc.Layer()}
			h := *tc.Handler()
			h.obj = layerSpy

			w, r := prepareTestRequest(tc, bktName, "", tt.body)
			r.Header.Set(api.AmzExpectedBucketOwner, "wrong-owner")
			spy := &writeHeaderSpy{ResponseRecorder: w}

			tt.call(&h, spy, r)

			require.Equal(t, []int{http.StatusForbidden}, spy.statuses)
			require.Zero(t, layerSpy.calls)
			require.NotContains(t, spy.Body.String(), "ObjectOwnership")

			var resp struct {
				XMLName xml.Name `xml:"Error"`
				Code    string   `xml:"Code"`
			}
			readResponse(t, spy.ResponseRecorder, http.StatusForbidden, &resp)
			require.Equal(t, "AccessDenied", resp.Code)

			got, err := tc.Layer().GetBucketInfo(tc.Context(), bktName)
			require.NoError(t, err)
			require.Equal(t, data.BucketOwner(data.BucketOwnerObjectWriter), got.Settings.BucketOwner)
		})
	}
}
