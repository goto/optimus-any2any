package config_test

import (
	"testing"

	"github.com/goto/optimus-any2any/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSourceOSSConfigLazyQuotes(t *testing.T) {
	t.Run("defaults to false", func(t *testing.T) {
		cfg, err := config.SourceOSS()
		require.NoError(t, err)
		assert.False(t, cfg.CSVLazyQuotes)
	})

	t.Run("parses OSS__CSV_LAZY_QUOTES=true", func(t *testing.T) {
		cfg, err := config.SourceOSS("OSS__CSV_LAZY_QUOTES=true")
		require.NoError(t, err)
		assert.True(t, cfg.CSVLazyQuotes)
	})
}
