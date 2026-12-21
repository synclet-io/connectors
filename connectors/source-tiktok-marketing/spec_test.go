package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSpecIncludeDeletedAdsInReports(t *testing.T) {
	spec, err := Source{}.Spec(t.Context())
	require.NoError(t, err)
	props := spec.ConnectionSpecification.Properties.Properties
	p, ok := props["include_deleted_ads_in_reports"]
	require.True(t, ok)
	assert.Equal(t, typed(booleanType), p.PropertyType)
	assert.Equal(t, false, p.Default)
	assert.Equal(t, "Ad-level reports leave out ads deleted by the time they are read; with this field a second request per report window reads them.",
		p.Description)
	require.NotNil(t, p.Order)
	assert.Equal(t, *props["include_deleted"].Order+1, *p.Order, "it follows include_deleted")
	assert.NotContains(t, spec.ConnectionSpecification.Required, "include_deleted_ads_in_reports")
}
