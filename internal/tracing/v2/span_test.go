package tracing

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestGetSpanName(t *testing.T) {
	t.Run("empty label returns component type", func(t *testing.T) {
		assert.Equal(t, "processor", GetSpanName("processor", ""))
	})

	t.Run("non-empty label returns label", func(t *testing.T) {
		assert.Equal(t, "my_processor", GetSpanName("processor", "my_processor"))
	})
}
