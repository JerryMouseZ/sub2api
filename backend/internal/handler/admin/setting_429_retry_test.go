package admin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestAdmin429RetrySetting(t *testing.T) {
	repo := &pr612AdminSettingRepo{settingHandlerRepoStub{values: map[string]string{
		service.SettingKeyRateLimit429CooldownSettings: `{"enabled":true,"cooldown_seconds":15}`,
	}}}
	svc := service.NewSettingService(repo, nil)
	h := NewSettingHandler(svc, nil, nil, nil, nil, nil, nil)
	call := func(body string, status int) int64 {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		method := http.MethodPut
		if body == "" {
			method = http.MethodGet
		}
		c.Request = httptest.NewRequest(method, "/api/v1/admin/settings/rate-limit-429-cooldown", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		if body == "" {
			h.GetRateLimit429CooldownSettings(c)
		} else {
			h.UpdateRateLimit429CooldownSettings(c)
		}
		require.Equal(t, status, rec.Code, rec.Body.String())
		n := gjson.Get(rec.Body.String(), "data.retry_count")
		if status == 200 {
			require.True(t, n.Exists())
		}
		return n.Int()
	}
	require.Zero(t, call("", 200))
	require.EqualValues(t, 1, call(`{"retry_count":1}`, 200))
	stored, err := svc.GetRateLimit429CooldownSettings(t.Context())
	require.NoError(t, err)
	require.True(t, stored.Enabled)
	require.Equal(t, 15, stored.CooldownSeconds)
	call("{}", 400)
	call("null", 400)

	require.EqualValues(t, 2, call(`{"enabled":false,"cooldown_seconds":15,"retry_count":2}`, 200))
	require.EqualValues(t, 2, call(`{"enabled":true,"cooldown_seconds":10}`, 200))
	for _, bad := range []string{"-1", "11", "0.4", `"2"`} {
		call(`{"enabled":false,"cooldown_seconds":15,"retry_count":`+bad+`}`, 400)
	}
	require.EqualValues(t, 2, call("", 200))
	require.Zero(t, call(`{"enabled":false,"cooldown_seconds":15,"retry_count":0}`, 200))
	require.Zero(t, call("", 200))
}

func TestAdmin429CooldownBounds(t *testing.T) {
	key := service.SettingKeyRateLimit429CooldownSettings
	repo := &pr612AdminSettingRepo{settingHandlerRepoStub{values: map[string]string{
		key: `{"enabled":true,"cooldown_seconds":7201}`,
	}}}
	svc := service.NewSettingService(repo, nil)
	settings, err := svc.GetRateLimit429CooldownSettings(t.Context())
	require.NoError(t, err)
	require.Equal(t, 7200, settings.CooldownSeconds)

	original := repo.values[key]
	for _, seconds := range []int{0, 7201} {
		settings.CooldownSeconds = seconds
		require.ErrorContains(t, svc.SetRateLimit429CooldownSettings(t.Context(), settings), "cooldown_seconds")
		require.Equal(t, original, repo.values[key])
	}
	settings.Enabled = false
	settings.CooldownSeconds = 7201
	require.NoError(t, svc.SetRateLimit429CooldownSettings(t.Context(), settings))
	require.EqualValues(t, 7200, gjson.Get(repo.values[key], "cooldown_seconds").Int())
}
