package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Wei-Shaw/sub2api/internal/requestcapture"
	"github.com/Wei-Shaw/sub2api/internal/serverless"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/iprisk"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/pkg/xai"
	"golang.org/x/sync/singleflight"
	"sync"
)

const (
	GrokDefaultBaseURLModeAPI     = "api"
	GrokDefaultBaseURLModeUSEast1 = "us-east-1"
	GrokDefaultBaseURLModeUSWest2 = "us-west-2"
	GrokDefaultBaseURLModeEUWest1 = "eu-west-1"
	GrokDefaultBaseURLModeCLI     = "cli"
)

func normalizeGrokDefaultBaseURLMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case GrokDefaultBaseURLModeAPI:
		return GrokDefaultBaseURLModeAPI
	case GrokDefaultBaseURLModeUSEast1:
		return GrokDefaultBaseURLModeUSEast1
	case GrokDefaultBaseURLModeUSWest2:
		return GrokDefaultBaseURLModeUSWest2
	case GrokDefaultBaseURLModeEUWest1:
		return GrokDefaultBaseURLModeEUWest1
	case GrokDefaultBaseURLModeCLI:
		return GrokDefaultBaseURLModeCLI
	default:
		return GrokDefaultBaseURLModeCLI
	}
}

func GrokBaseURLForMode(mode string) string {
	switch normalizeGrokDefaultBaseURLMode(mode) {
	case GrokDefaultBaseURLModeAPI:
		return xai.DefaultBaseURL
	case GrokDefaultBaseURLModeUSEast1:
		return xai.DefaultUSEast1BaseURL
	case GrokDefaultBaseURLModeUSWest2:
		return xai.DefaultUSWest2BaseURL
	case GrokDefaultBaseURLModeEUWest1:
		return xai.DefaultEUWest1BaseURL
	default:
		return xai.DefaultCLIBaseURL
	}
}

func (s *SettingService) GetGrokDefaultBaseURLMode(ctx context.Context) string {
	if s == nil || s.settingRepo == nil {
		return GrokDefaultBaseURLModeCLI
	}
	dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gatewayForwardingDBTimeout)
	defer cancel()
	raw, err := s.settingRepo.GetValue(dbCtx, SettingKeyGrokDefaultBaseURLMode)
	if err != nil {
		return GrokDefaultBaseURLModeCLI
	}
	return normalizeGrokDefaultBaseURLMode(raw)
}

// IsGrokVideoSourceURLEnabled fails closed: lookup errors keep the xAI media
// URL hidden behind the authenticated content proxy.
func (s *SettingService) IsGrokVideoSourceURLEnabled(ctx context.Context) bool {
	if s == nil || s.settingRepo == nil {
		return false
	}
	dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gatewayForwardingDBTimeout)
	defer cancel()
	raw, err := s.settingRepo.GetValue(dbCtx, SettingKeyGrokVideoSourceURLEnabled)
	return err == nil && strings.TrimSpace(raw) == "true"
}

func (s *SettingService) GetGrokDefaultBaseURL(ctx context.Context) string {
	return GrokBaseURLForMode(s.GetGrokDefaultBaseURLMode(ctx))
}

func (s *SettingService) ResolveGrokBaseURL(ctx context.Context, account *Account) string {
	def := xai.DefaultCLIBaseURL
	if s != nil {
		def = s.GetGrokDefaultBaseURL(ctx)
	}
	if account == nil {
		return def
	}
	return account.GetGrokBaseURLOr(def)
}

var (
	ErrRegistrationDisabled   = infraerrors.Forbidden("REGISTRATION_DISABLED", "registration is currently disabled")
	ErrSettingNotFound        = infraerrors.NotFound("SETTING_NOT_FOUND", "setting not found")
	ErrDefaultSubGroupInvalid = infraerrors.BadRequest(
		"DEFAULT_SUBSCRIPTION_GROUP_INVALID",
		"default subscription group must exist and be subscription type",
	)
	ErrDefaultSubGroupDuplicate = infraerrors.BadRequest(
		"DEFAULT_SUBSCRIPTION_GROUP_DUPLICATE",
		"default subscription group cannot be duplicated",
	)
)

type SettingRepository interface {
	Get(ctx context.Context, key string) (*Setting, error)
	GetValue(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key, value string) error
	GetMultiple(ctx context.Context, keys []string) (map[string]string, error)
	SetMultiple(ctx context.Context, settings map[string]string) error
	GetAll(ctx context.Context) (map[string]string, error)
	Delete(ctx context.Context, key string) error
}

// DefaultSubscriptionGroupReader validates group references used by default subscriptions.
type DefaultSubscriptionGroupReader interface {
	GetByID(ctx context.Context, id int64) (*Group, error)
}

// WebSearchManagerBuilder creates a websearch.Manager from config (injected by infra layer).
// proxyURLs maps proxy ID to resolved URL for provider-level proxy support.
type WebSearchManagerBuilder func(cfg *WebSearchEmulationConfig, proxyURLs map[int64]string)

// ingressCache shares short-lived, immutable read results. Each service
// owns its own instance and clones mutable values at its API boundary.
type ingressCache[K comparable, V any] struct {
	mu      sync.RWMutex
	entries map[K]ingressEntry[V]
	epoch   atomic.Uint64
	flight  singleflight.Group
}

type ingressEntry[V any] struct {
	value     V
	cached    bool
	expiresAt time.Time
}

func (c *ingressCache[K, V]) invalidate() {
	c.mu.Lock()
	c.epoch.Add(1)
	c.entries = nil
	c.mu.Unlock()
}

func (c *ingressCache[K, V]) lookup(key K) (ingressEntry[V], bool) {
	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()
	return entry, ok && time.Now().Before(entry.expiresAt)
}

func (c *ingressCache[K, V]) store(key K, epoch uint64, entry ingressEntry[V]) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch != c.epoch.Load() {
		return
	}
	if c.entries == nil {
		c.entries = make(map[K]ingressEntry[V])
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= 4096 {
		for victim := range c.entries {
			delete(c.entries, victim)
			break
		}
	}
	c.entries[key] = entry
}

// The loader decides whether a successful result may outlive the flight.
// Retry once if a save superseded the read or a waiter outlived its TTL.
func (c *ingressCache[K, V]) get(ctx context.Context, key K, load func(context.Context) (V, bool, error)) (V, error) {
	var zero V
	for range 2 {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		epoch := c.epoch.Load()
		if entry, ok := c.lookup(key); ok && epoch == c.epoch.Load() {
			return entry.value, nil
		}
		flightKey := fmt.Sprintf("%d:%v", epoch, key)
		ch := c.flight.DoChan(flightKey, func() (any, error) {
			if entry, ok := c.lookup(key); ok {
				return entry, nil
			}
			fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			started := time.Now()
			value, cacheable, err := load(fetchCtx)
			expiresAt := started.Add(time.Second)
			entry := ingressEntry[V]{value: value, expiresAt: expiresAt}
			if err == nil && cacheable && time.Now().Before(expiresAt) {
				entry.cached = true
				c.store(key, epoch, entry)
			}
			return entry, err
		})
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case res := <-ch:
			entry, ok := res.Val.(ingressEntry[V])
			if !ok || epoch != c.epoch.Load() {
				continue
			}
			if res.Err != nil || !entry.cached || time.Now().Before(entry.expiresAt) {
				return entry.value, res.Err
			}
		}
	}
	return zero, ErrServiceUnavailable
}

// Each switch has one independent reader. Only callers already waiting at
// dispatch may share a result, even within a single HTTP request.
type openAISettingReader struct {
	mu      sync.Mutex
	running bool
	pending *openAISettingRead
}

type openAISettingRead struct {
	done    chan struct{}
	waiters int
	value   string
	err     error
}

func (r *openAISettingReader) read(ctx context.Context, repo SettingRepository, key string) string {
	value, err := r.readErr(ctx, repo, key)
	if err != nil {
		return ""
	}
	return value
}

func (r *openAISettingReader) readErr(ctx context.Context, repo SettingRepository, key string) (string, error) {
	if repo == nil {
		return "", errors.New("setting repository unavailable")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if servertiming.Active(ctx) {
		return readOpenAISwitchErr(ctx, repo, key)
	}

	r.mu.Lock()
	if r.pending == nil {
		r.pending = &openAISettingRead{done: make(chan struct{})}
	}
	batch := r.pending
	batch.waiters++
	if !r.running {
		r.running = true
		go r.drain(repo, key)
	}
	r.mu.Unlock()

	select {
	case <-ctx.Done():
		r.mu.Lock()
		batch.waiters--
		r.mu.Unlock()
		return "", ctx.Err()
	case <-batch.done:
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return batch.value, batch.err
	}
}

func (r *openAISettingReader) drain(repo SettingRepository, key string) {
	for {
		r.mu.Lock()
		batch := r.pending
		if batch == nil || batch.waiters == 0 {
			r.pending = nil
			r.running = false
			r.mu.Unlock()
			return
		}
		// Seal before GetValue. Arrivals during SQL form the next batch.
		r.pending = nil
		r.mu.Unlock()

		// A single canceled waiter must not cancel another request's read.
		fetchCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		batch.value, batch.err = readOpenAISwitchErr(fetchCtx, repo, key)
		cancel()
		close(batch.done)
	}
}

func readOpenAISwitchErr(ctx context.Context, repo SettingRepository, key string) (value string, err error) {
	// The shared worker runs outside the request's panic recovery boundary.
	defer func() {
		if v := recover(); v != nil {
			slog.Error("OpenAI setting read panicked", "key", key, "type", fmt.Sprintf("%T", v))
			value = ""
			err = fmt.Errorf("setting read panicked: %T", v)
		}
	}()
	value, err = repo.GetValue(ctx, key)
	if err != nil {
		return "", err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	return value, nil
}

// SettingService 系统设置服务
type SettingService struct {
	omitHistoryReads                   openAISettingReader
	sameUserReads                      openAISettingReader
	omit400HistoryReads                openAISettingReader
	fastPolicyReads                    openAISettingReader
	multiGroupReads                    openAISettingReader
	retry429                           retry429Cache
	groupQualityPolicyCache            groupQualityPolicyCache
	scopedAdminKeyRepo                 ScopedAdminKeyRepository
	IPRisk                             *iprisk.Manager     // Initialized before requests start.
	Serverless                         *serverless.Manager // Initialized before requests start.
	modelBillingCache                  modelBillingConfigCache
	prioritySchedulingConfig           priorityConfigCache
	requestCapture                     *requestcapture.Manager
	astraRoutingMu                     sync.Mutex
	astraRoutingCache                  *config.AstraRoutingSettings
	astraRoutingExpires                time.Time
	settingRepo                        SettingRepository
	defaultSubGroupReader              DefaultSubscriptionGroupReader
	proxyRepo                          ProxyRepository // for resolving websearch provider proxy URLs
	cfg                                *config.Config
	onUpdate                           func() // Stable dispatcher for settings writers.
	updateMu                           sync.Mutex
	updateCallback                     func()
	updateListeners                    []func()
	version                            string // Application version
	webSearchManagerBuilder            WebSearchManagerBuilder
	antigravityUAVersionCache          atomic.Value // *cachedAntigravityUserAgentVersion
	antigravityUAVersionSF             singleflight.Group
	openAICodexUACache                 atomic.Value // *cachedOpenAICodexUserAgent
	openAICodexUASF                    singleflight.Group
	openAICodexVersionCache            atomic.Value // *cachedOpenAICodexClientVersion
	openAICodexVersionSF               singleflight.Group
	openAICodexTicketEnabledCache      atomic.Value // *cachedOpenAICodexTicketEnabled
	openAIRequestTimezoneEnabledCache  atomic.Value // *cachedOpenAIRequestTimezoneEnabled
	openAIRequestTimezoneAutoCache     atomic.Value // *cachedOpenAIRequestTimezoneAuto
	openAIRequestTimezoneEnabledSF     singleflight.Group
	openAIRequestTimezoneAutoSF        singleflight.Group
	openAICodexTicketEnabledSF         singleflight.Group
	openAICodexTicketFailClosedCache   atomic.Value // *cachedOpenAICodexTicketFailClosed
	openAICodexTicketFailClosedSF      singleflight.Group
	openAICodexTicketModelsCache       atomic.Value // *cachedOpenAICodexTicketModels
	openAICodexTicketModelsSF          singleflight.Group
	openAICodexTicketHarvestProxyCache atomic.Value // *cachedOpenAICodexTicketHarvestProxy
	openAICodexTicketHarvestProxySF    singleflight.Group
	openAICodexTicketHarvestScopeCache atomic.Value // *cachedOpenAICodexTicketHarvestScope
	openAICodexTicketHarvestScopeSF    singleflight.Group
	codexRestrictionPolicyCache        atomic.Value // *cachedCodexRestrictionPolicy
	codexRestrictionPolicySF           singleflight.Group
	claudeCodeVersionCache             atomic.Value // *cachedClaudeCodeClientVersion
	claudeCodeVersionSF                singleflight.Group

	cyberSessionBlockRuntimeMu    sync.Mutex
	cyberSessionBlockRuntimeCache atomic.Value // *cachedCyberSessionBlockRuntime
	cyberSessionBlockRuntimeSF    singleflight.Group
	safetyPromptRuntimeCache      atomic.Value // *cachedSafetyPromptRuntime

	// panelRateLimitCache 面板 API 限流配置进程内缓存（*cachedPanelRateLimitSettings）。
	// 面板每个认证请求都会读取，禁止在热路径上直接访问 DB。
	panelRateLimitCache atomic.Value
	panelRateLimitSF    singleflight.Group

	// openAIQuotaAutoPauseSettingsCache holds the most recently observed quota auto-pause
	// settings. GetOpenAIQuotaAutoPauseSettings reads this atomic.Value on the request hot
	// path without ever blocking on the DB; when the cached entry expires, a background
	// goroutine refreshes it via openAIQuotaAutoPauseSettingsSF (stale-while-revalidate).
	// This per-service field also gives tests natural isolation — each SettingService
	// instance owns its own cache, no shared package-level state.
	openAIQuotaAutoPauseSettingsCache atomic.Value // *cachedOpenAIQuotaAutoPauseSettings
	openAIQuotaAutoPauseSettingsSF    singleflight.Group
	openAIAPIKeyHealthBreakerCache    atomic.Value // *cachedOpenAIAPIKeyHealthBreakerSettings

	// openAIResponseHeaderTimeoutCache lets the HTTP upstream client read the
	// admin-configurable OpenAI response-header timeout without a DB hit per
	// request. SetOpenAIResponseHeaderTimeoutSettings refreshes it immediately.
	openAIResponseHeaderTimeoutCache atomic.Value // *cachedOpenAIResponseHeaderTimeoutSettings
	openAIResponseHeaderTimeoutSF    singleflight.Group
	openAIResponseHeaderTimeoutMu    sync.Mutex
	openAIResponseHeaderTimeoutGen   uint64 // guarded by Mu; successful saves supersede in-flight reads
	openAIWebSocketIngressCache      atomic.Pointer[cachedOpenAIWebSocketIngressMode]
	openAIWebSocketIngressSF         singleflight.Group
	openAIWebSocketIngressMu         sync.Mutex

	channelMonitorRuntimeListenersMu sync.Mutex
	channelMonitorRuntimeListeners   []func()
	codexHarvestWakeOnce             sync.Once
	codexHarvestWake                 chan struct{}
}

// DefaultPlatformQuotaSetting 单 platform 三档限额（nil = 沿用上层；0 = 显式禁用；>0 = 上限）
type DefaultPlatformQuotaSetting struct {
	DailyLimitUSD   *float64 `json:"daily"`
	WeeklyLimitUSD  *float64 `json:"weekly"`
	MonthlyLimitUSD *float64 `json:"monthly"`
}

// HasAnyLimit 报告是否至少配置了一档限额（0 也算配置）。nil receiver 视为未配置。
func (q *DefaultPlatformQuotaSetting) HasAnyLimit() bool {
	return q != nil && (q.DailyLimitUSD != nil || q.WeeklyLimitUSD != nil || q.MonthlyLimitUSD != nil)
}

type ProviderDefaultGrantSettings struct {
	Balance          float64
	Concurrency      int
	Subscriptions    []DefaultSubscriptionSetting
	GrantOnSignup    bool
	GrantOnFirstBind bool
	PlatformQuotas   map[string]*DefaultPlatformQuotaSetting // key = platform name
}

type AuthSourceDefaultSettings struct {
	Email                        ProviderDefaultGrantSettings
	LinuxDo                      ProviderDefaultGrantSettings
	OIDC                         ProviderDefaultGrantSettings
	WeChat                       ProviderDefaultGrantSettings
	GitHub                       ProviderDefaultGrantSettings
	Google                       ProviderDefaultGrantSettings
	DingTalk                     ProviderDefaultGrantSettings
	ForceEmailOnThirdPartySignup bool
}

type authSourceDefaultKeySet struct {
	// source 是 auth source 标识（如 "email"、"github"），仅用于 parse 时
	// slog.Warn 诊断输出，不再参与 key 拼接（platformQuotas 字段已存完整 key）。
	source           string
	balance          string
	concurrency      string
	subscriptions    string
	grantOnSignup    string
	grantOnFirstBind string
	platformQuotas   string // SettingKeyAuthSourcePlatformQuotas(source)
}

var (
	emailAuthSourceDefaultKeys = authSourceDefaultKeySet{
		source:           "email",
		balance:          SettingKeyAuthSourceDefaultEmailBalance,
		concurrency:      SettingKeyAuthSourceDefaultEmailConcurrency,
		subscriptions:    SettingKeyAuthSourceDefaultEmailSubscriptions,
		grantOnSignup:    SettingKeyAuthSourceDefaultEmailGrantOnSignup,
		grantOnFirstBind: SettingKeyAuthSourceDefaultEmailGrantOnFirstBind,
		platformQuotas:   SettingKeyAuthSourcePlatformQuotas("email"),
	}
	linuxDoAuthSourceDefaultKeys = authSourceDefaultKeySet{
		source:           "linuxdo",
		balance:          SettingKeyAuthSourceDefaultLinuxDoBalance,
		concurrency:      SettingKeyAuthSourceDefaultLinuxDoConcurrency,
		subscriptions:    SettingKeyAuthSourceDefaultLinuxDoSubscriptions,
		grantOnSignup:    SettingKeyAuthSourceDefaultLinuxDoGrantOnSignup,
		grantOnFirstBind: SettingKeyAuthSourceDefaultLinuxDoGrantOnFirstBind,
		platformQuotas:   SettingKeyAuthSourcePlatformQuotas("linuxdo"),
	}
	oidcAuthSourceDefaultKeys = authSourceDefaultKeySet{
		source:           "oidc",
		balance:          SettingKeyAuthSourceDefaultOIDCBalance,
		concurrency:      SettingKeyAuthSourceDefaultOIDCConcurrency,
		subscriptions:    SettingKeyAuthSourceDefaultOIDCSubscriptions,
		grantOnSignup:    SettingKeyAuthSourceDefaultOIDCGrantOnSignup,
		grantOnFirstBind: SettingKeyAuthSourceDefaultOIDCGrantOnFirstBind,
		platformQuotas:   SettingKeyAuthSourcePlatformQuotas("oidc"),
	}
	weChatAuthSourceDefaultKeys = authSourceDefaultKeySet{
		source:           "wechat",
		balance:          SettingKeyAuthSourceDefaultWeChatBalance,
		concurrency:      SettingKeyAuthSourceDefaultWeChatConcurrency,
		subscriptions:    SettingKeyAuthSourceDefaultWeChatSubscriptions,
		grantOnSignup:    SettingKeyAuthSourceDefaultWeChatGrantOnSignup,
		grantOnFirstBind: SettingKeyAuthSourceDefaultWeChatGrantOnFirstBind,
		platformQuotas:   SettingKeyAuthSourcePlatformQuotas("wechat"),
	}
	gitHubAuthSourceDefaultKeys = authSourceDefaultKeySet{
		source:           "github",
		balance:          SettingKeyAuthSourceDefaultGitHubBalance,
		concurrency:      SettingKeyAuthSourceDefaultGitHubConcurrency,
		subscriptions:    SettingKeyAuthSourceDefaultGitHubSubscriptions,
		grantOnSignup:    SettingKeyAuthSourceDefaultGitHubGrantOnSignup,
		grantOnFirstBind: SettingKeyAuthSourceDefaultGitHubGrantOnFirstBind,
		platformQuotas:   SettingKeyAuthSourcePlatformQuotas("github"),
	}
	googleAuthSourceDefaultKeys = authSourceDefaultKeySet{
		source:           "google",
		balance:          SettingKeyAuthSourceDefaultGoogleBalance,
		concurrency:      SettingKeyAuthSourceDefaultGoogleConcurrency,
		subscriptions:    SettingKeyAuthSourceDefaultGoogleSubscriptions,
		grantOnSignup:    SettingKeyAuthSourceDefaultGoogleGrantOnSignup,
		grantOnFirstBind: SettingKeyAuthSourceDefaultGoogleGrantOnFirstBind,
		platformQuotas:   SettingKeyAuthSourcePlatformQuotas("google"),
	}
	dingTalkAuthSourceDefaultKeys = authSourceDefaultKeySet{
		source:           "dingtalk",
		balance:          SettingKeyAuthSourceDefaultDingTalkBalance,
		concurrency:      SettingKeyAuthSourceDefaultDingTalkConcurrency,
		subscriptions:    SettingKeyAuthSourceDefaultDingTalkSubscriptions,
		grantOnSignup:    SettingKeyAuthSourceDefaultDingTalkGrantOnSignup,
		grantOnFirstBind: SettingKeyAuthSourceDefaultDingTalkGrantOnFirstBind,
		platformQuotas:   SettingKeyAuthSourcePlatformQuotas("dingtalk"),
	}
)

const (
	defaultAuthSourceBalance     = 0
	defaultAuthSourceConcurrency = 5
	defaultWeChatConnectMode     = "open"
	defaultWeChatConnectScopes   = "snsapi_login"
	defaultWeChatConnectFrontend = "/auth/wechat/callback"
	defaultGitHubOAuthAuthorize  = "https://github.com/login/oauth/authorize"
	defaultGitHubOAuthToken      = "https://github.com/login/oauth/access_token"
	defaultGitHubOAuthUserInfo   = "https://api.github.com/user"
	defaultGitHubOAuthEmails     = "https://api.github.com/user/emails"
	defaultGitHubOAuthScopes     = "read:user user:email"
	defaultGitHubOAuthFrontend   = "/auth/oauth/callback"
	defaultGoogleOAuthAuthorize  = "https://accounts.google.com/o/oauth2/v2/auth"
	defaultGoogleOAuthToken      = "https://oauth2.googleapis.com/token"
	defaultGoogleOAuthUserInfo   = "https://openidconnect.googleapis.com/v1/userinfo"
	defaultGoogleOAuthScopes     = "openid email profile"
	defaultGoogleOAuthFrontend   = "/auth/oauth/callback"
	defaultLoginAgreementMode    = "modal"
	defaultLoginAgreementDate    = "2026-03-31"
)

// NewSettingService 创建系统设置服务实例
func NewSettingService(settingRepo SettingRepository, cfg *config.Config) *SettingService {
	s := &SettingService{settingRepo: settingRepo, cfg: cfg}
	s.onUpdate = s.notifyUpdate
	if cfg != nil {
		cfg.SetAstraRoutingLoader(s.astraRoutingRuntime)
	}
	return s
}

// SetDefaultSubscriptionGroupReader injects an optional group reader for default subscription validation.
func (s *SettingService) SetDefaultSubscriptionGroupReader(reader DefaultSubscriptionGroupReader) {
	s.defaultSubGroupReader = reader
}

// SetProxyRepository injects a proxy repo for resolving websearch provider proxy URLs.
func (s *SettingService) SetProxyRepository(repo ProxyRepository) {
	s.proxyRepo = repo
}

func (s *SettingService) LoadForwardedClientIPSettings(ctx context.Context) error {
	if s == nil || s.cfg == nil || s.settingRepo == nil {
		return nil
	}

	values, err := s.settingRepo.GetMultiple(ctx, []string{
		SettingKeyAPIKeyACLTrustForwardedIP,
		SettingKeyForwardedClientIPHeaders,
		settingKeyForwardedClientIPModeV2,
	})
	if err != nil {
		s.cfg.SetForwardedClientIPSettings(false, nil)
		return fmt.Errorf("get forwarded client ip settings: %w", err)
	}

	enabled := s.cfg.Security.TrustForwardedIPForAPIKeyACL
	headers := s.cfg.ForwardedClientIPSettings().Headers
	storedValue, hasStoredValue := values[SettingKeyAPIKeyACLTrustForwardedIP]
	if hasStoredValue {
		enabled = storedValue == "true"
	}

	var headersErr error
	if storedHeaders, ok := values[SettingKeyForwardedClientIPHeaders]; ok {
		headers, headersErr = parseForwardedClientIPHeadersSetting(storedHeaders)
		if headersErr != nil {
			enabled = false
			headers = []string{}
			headersErr = fmt.Errorf("load forwarded client ip headers: %w", headersErr)
		}
	}

	updates := make(map[string]string)
	if _, hasStoredHeaders := values[SettingKeyForwardedClientIPHeaders]; !hasStoredHeaders {
		headersJSON, marshalErr := json.Marshal(headers)
		if marshalErr != nil {
			headers = []string{}
			headersErr = errors.Join(headersErr, fmt.Errorf("marshal forwarded client ip headers: %w", marshalErr))
			headersJSON = []byte("[]")
		}
		updates[SettingKeyForwardedClientIPHeaders] = string(headersJSON)
	}
	if values[settingKeyForwardedClientIPModeV2] != "true" {
		updates[settingKeyForwardedClientIPModeV2] = "true"
		// Before this migration, new installations persisted false by default.
		// Restore compatibility only when no trusted-proxy policy was configured.
		if headersErr == nil && hasStoredValue && !enabled && !s.cfg.Server.TrustedProxiesConfigured {
			enabled = true
			updates[SettingKeyAPIKeyACLTrustForwardedIP] = "true"
		}
	}
	if len(updates) > 0 {
		if err := s.settingRepo.SetMultiple(ctx, updates); err != nil {
			s.cfg.SetForwardedClientIPSettings(enabled, headers)
			return errors.Join(headersErr, fmt.Errorf("migrate forwarded client ip setting: %w", err))
		}
	}

	s.cfg.SetForwardedClientIPSettings(enabled, headers)
	return headersErr
}

var qqConnectSettingKeys = []string{
	SettingKeyQQConnectEnabled,
	SettingKeyQQConnectAppID,
	SettingKeyQQConnectAppKey,
	SettingKeyQQConnectRedirectURL,
	SettingKeyQQConnectFrontendRedirectURL,
}

// GetAllSettings 获取所有系统设置
func (s *SettingService) GetAllSettings(ctx context.Context) (*SystemSettings, error) {
	settings, err := s.settingRepo.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("get all settings: %w", err)
	}

	return s.parseSettings(settings), nil
}

// SetOnUpdateCallback sets a callback function to be called when settings are updated
// This is used for cache invalidation (e.g., HTML cache in frontend server)
func (s *SettingService) SetOnUpdateCallback(callback func()) {
	s.updateMu.Lock()
	s.initUpdateDispatcherLocked()
	s.updateCallback = callback
	s.updateMu.Unlock()
}

// Package-local callers can also construct a SettingService directly.
func (s *SettingService) initUpdateDispatcherLocked() {
	if s.onUpdate == nil {
		s.onUpdate = s.notifyUpdate
	}
}

// AddOnUpdate registers a cache invalidator independently of the server callback.
func (s *SettingService) AddOnUpdate(fn func()) {
	if fn == nil {
		return
	}
	s.updateMu.Lock()
	s.initUpdateDispatcherLocked()
	s.updateListeners = append(s.updateListeners, fn)
	s.updateMu.Unlock()
}

func (s *SettingService) notifyUpdate() {
	s.updateMu.Lock()
	// Registrations only append. Invoke the snapshot outside the lock.
	listeners, callback := s.updateListeners, s.updateCallback
	s.updateMu.Unlock()
	for _, fn := range listeners {
		fn()
	}
	if callback != nil {
		callback()
	}
}

// Set notifies local caches only after the single-setting write succeeds.
func (s *SettingService) Set(ctx context.Context, key, value string) error {
	if err := s.settingRepo.Set(ctx, key, value); err != nil {
		return err
	}
	s.notifyUpdate()
	return nil
}

// SubscribeChannelMonitorRuntime registers a listener that is invoked after
// settings are successfully persisted (and process caches refreshed).
// Used by ChannelMonitorRunner / ChannelMonitorV2Aggregator for immediate
// mode flips without waiting for poll intervals.
func (s *SettingService) SubscribeChannelMonitorRuntime(listener func()) (unsubscribe func()) {
	if s == nil || listener == nil {
		return func() {}
	}
	s.channelMonitorRuntimeListenersMu.Lock()
	s.channelMonitorRuntimeListeners = append(s.channelMonitorRuntimeListeners, listener)
	idx := len(s.channelMonitorRuntimeListeners) - 1
	s.channelMonitorRuntimeListenersMu.Unlock()
	return func() {
		s.channelMonitorRuntimeListenersMu.Lock()
		defer s.channelMonitorRuntimeListenersMu.Unlock()
		if idx < 0 || idx >= len(s.channelMonitorRuntimeListeners) {
			return
		}
		s.channelMonitorRuntimeListeners[idx] = nil
	}
}

func (s *SettingService) notifyChannelMonitorRuntimeListeners() {
	if s == nil {
		return
	}
	s.channelMonitorRuntimeListenersMu.Lock()
	listeners := make([]func(), 0, len(s.channelMonitorRuntimeListeners))
	for _, l := range s.channelMonitorRuntimeListeners {
		if l != nil {
			listeners = append(listeners, l)
		}
	}
	s.channelMonitorRuntimeListenersMu.Unlock()
	for _, l := range listeners {
		func(fn func()) {
			defer func() {
				if recovered := recover(); recovered != nil {
					_ = recovered // keep settings path healthy
				}
			}()
			fn()
		}(l)
	}
}

// SetVersion sets the application version for injection into public settings
func (s *SettingService) SetVersion(version string) {
	s.version = version
}

// getStringOrDefault 获取字符串值或默认值
func (s *SettingService) getStringOrDefault(settings map[string]string, key, defaultValue string) string {
	if value, ok := settings[key]; ok && value != "" {
		return value
	}
	return defaultValue
}
