package handler

import (
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/sjson"
)

func TestOpenAIRequestEnvelopeHandlerRefresh(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/", nil)
	body := []byte(`{"model":"gpt-5","reasoning_effort":"high"}`)
	first := refreshOpenAIEnvelope(c, body)
	old := c.Request.Context()
	if refreshOpenAIEnvelope(c, body) != first || c.Request.Context() != old {
		t.Fatal("rebound unchanged request")
	}
	updated, err := sjson.SetBytes(body, "reasoning_effort", "low")
	if err != nil {
		t.Fatal(err)
	}
	next := refreshOpenAIEnvelope(c, updated)
	if next == first || service.OpenAIRequestEnvelopeFromGin(c, updated) != next || service.OpenAIRequestEnvelopeFor(c.Request.Context(), updated) != next || service.OpenAIRequestEnvelopeFromGin(c, body) != nil || service.OpenAIRequestEnvelopeFor(old, updated) != nil || next.ExplicitRequestedEffort != "low" {
		t.Fatal("stale envelope")
	}
}
