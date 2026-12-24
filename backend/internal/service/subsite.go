package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

var ErrSubsiteForbidden = infraerrors.Forbidden("SITE_ACCESS_DENIED", "This account or resource does not belong to this site")
var ErrSubsiteUnavailable = infraerrors.ServiceUnavailable("SITE_UNAVAILABLE", "This site is unavailable")

type Subsite struct {
	ID           int64     `json:"id"`
	OwnerUserID  int64     `json:"owner_user_id"`
	Status       string    `json:"status"`
	SiteName     string    `json:"site_name"`
	SiteSubtitle string    `json:"site_subtitle"`
	LogoURL      string    `json:"logo_url"`
	ContactURL   string    `json:"contact_url"`
	FooterText   string    `json:"footer_text"`
	CreatedAt    time.Time `json:"created_at"`
}
type SubsiteTenant = Subsite

func (s *Subsite) IsActive() bool { return s != nil && s.Status == "active" }

type subsiteContextKey struct{}

func WithSubsiteTenant(ctx context.Context, site *Subsite) context.Context {
	return context.WithValue(ctx, subsiteContextKey{}, site)
}
func SubsiteTenantFromContext(ctx context.Context) (*Subsite, bool) {
	if ctx == nil {
		return nil, false
	}
	s, ok := ctx.Value(subsiteContextKey{}).(*Subsite)
	return s, ok && s != nil
}
func SubsiteIDFromContext(ctx context.Context) *int64 {
	if s, ok := SubsiteTenantFromContext(ctx); ok {
		id := s.ID
		return &id
	}
	return nil
}
func CheckSubsiteUser(ctx context.Context, u *User) error {
	if u == nil {
		return ErrSubsiteForbidden
	}
	s, ok := SubsiteTenantFromContext(ctx)
	if !ok {
		return nil
	} // Main API endpoint remains usable, with the user's immutable site pricing.
	if !s.IsActive() || u.SubsiteID == nil || *u.SubsiteID != s.ID {
		return ErrSubsiteForbidden
	}
	return nil
}

type SubsiteDomain struct {
	ID                int64  `json:"id"`
	SubsiteID         int64  `json:"subsite_id"`
	Domain            string `json:"domain"`
	VerificationToken string `json:"verification_token,omitempty"`
	Status            string `json:"status"`
}
type SubsiteGroup struct {
	GroupID            int64   `json:"group_id"`
	GroupName          string  `json:"group_name"`
	Enabled            bool    `json:"enabled"`
	DisplayName        string  `json:"display_name"`
	PurchaseMultiplier float64 `json:"purchase_multiplier"`
	SellMultiplier     float64 `json:"sell_multiplier"`
}
type SubsiteCustomer struct {
	ID        int64     `json:"id"`
	Username  string    `json:"username"`
	Email     string    `json:"email"`
	Status    string    `json:"status"`
	Balance   float64   `json:"balance"`
	CreatedAt time.Time `json:"created_at"`
}
type SubsiteRepository interface {
	Resolve(context.Context, string) (*Subsite, bool, error)
	Get(context.Context, int64) (*Subsite, error)
	List(context.Context, int64, bool) ([]Subsite, error)
	Create(context.Context, int64, string) (*Subsite, error)
	UpdateBrand(context.Context, int64, int64, Subsite) error
	SetStatus(context.Context, int64, string) error
	Domains(context.Context, int64) ([]SubsiteDomain, error)
	AddDomain(context.Context, int64, int64, string, string) (*SubsiteDomain, error)
	VerifyDomain(context.Context, int64, int64, int64, string) error
	RevokeDomain(context.Context, int64, int64, int64) error
	Groups(context.Context, int64) ([]SubsiteGroup, error)
	SetGroup(context.Context, int64, int64, bool, SubsiteGroup) error
	Customers(context.Context, int64, int, int) ([]SubsiteCustomer, error)
	SetCustomerStatus(context.Context, int64, int64, int64, string) error
}
type subsiteHost struct {
	site  *Subsite
	known bool
}

func cloneSubsite(site *Subsite) *Subsite {
	if site == nil {
		return nil
	}
	copy := *site
	return &copy
}

type SubsiteService struct {
	hosts       ingressCache[string, subsiteHost]
	repo        SubsiteRepository
	settings    *SettingService
	dnsResolver SubsiteDNSResolver
}

func NewSubsiteService(repo SubsiteRepository, settings *SettingService) *SubsiteService {
	s := &SubsiteService{repo: repo, settings: settings, dnsResolver: NewDefaultSubsiteDNSResolver()}
	if settings != nil {
		settings.AddOnUpdate(s.InvalidateHostCache)
	}
	if repo != nil {
		s.repo = &subsiteWrites{SubsiteRepository: repo, invalidate: s.InvalidateHostCache}
		// Admin ledger handlers use this optional extension via Repository().
		if ledger, ok := repo.(SubsiteLedgerReader); ok {
			s.repo = struct {
				SubsiteRepository
				SubsiteLedgerReader
			}{s.repo, ledger}
		}
	}
	return s
}
func (s *SubsiteService) Repository() SubsiteRepository { return s.repo }
func (s *SubsiteService) Enabled(ctx context.Context) (bool, error) {
	return s.settings.IsSubsitesEnabled(ctx)
}
func (s *SubsiteService) InvalidateHostCache() {
	s.hosts.invalidate()
}

func (s *SubsiteService) Resolve(ctx context.Context, host string) (*Subsite, bool, error) {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	result, err := s.hosts.get(ctx, host, func(fetchCtx context.Context) (subsiteHost, bool, error) {
		site, known, err := s.repo.Resolve(fetchCtx, host)
		cacheable := err == nil && !known
		if err != nil || !known {
			return subsiteHost{site: cloneSubsite(site), known: known}, cacheable, err
		}
		enabled, err := s.Enabled(fetchCtx)
		if err != nil {
			return subsiteHost{known: true}, false, err
		}
		if !enabled || !site.IsActive() {
			return subsiteHost{known: true}, false, ErrSubsiteUnavailable
		}
		return subsiteHost{site: site, known: true}, false, nil
	})
	return cloneSubsite(result.site), result.known, err
}

// Handlers also mutate sites through Repository(). Invalidate after a successful
// write so reads started before commit cannot repopulate the host cache.
type subsiteWrites struct {
	SubsiteRepository
	invalidate func()
}

func (r *subsiteWrites) after(err error) error {
	if err == nil {
		r.invalidate()
	}
	return err
}

func (r *subsiteWrites) Create(ctx context.Context, user int64, name string) (*Subsite, error) {
	site, err := r.SubsiteRepository.Create(ctx, user, name)
	return site, r.after(err)
}

func (r *subsiteWrites) UpdateBrand(ctx context.Context, id, user int64, brand Subsite) error {
	return r.after(r.SubsiteRepository.UpdateBrand(ctx, id, user, brand))
}

func (r *subsiteWrites) SetStatus(ctx context.Context, id int64, status string) error {
	return r.after(r.SubsiteRepository.SetStatus(ctx, id, status))
}

func (r *subsiteWrites) AddDomain(ctx context.Context, id, user int64, domain, token string) (*SubsiteDomain, error) {
	d, err := r.SubsiteRepository.AddDomain(ctx, id, user, domain, token)
	return d, r.after(err)
}

func (r *subsiteWrites) VerifyDomain(ctx context.Context, id, user, domain int64, token string) error {
	return r.after(r.SubsiteRepository.VerifyDomain(ctx, id, user, domain, token))
}

func (r *subsiteWrites) RevokeDomain(ctx context.Context, id, user, domain int64) error {
	return r.after(r.SubsiteRepository.RevokeDomain(ctx, id, user, domain))
}

func (r *subsiteWrites) SetGroup(ctx context.Context, id, user int64, admin bool, g SubsiteGroup) error {
	return r.after(r.SubsiteRepository.SetGroup(ctx, id, user, admin, g))
}

func (r *subsiteWrites) SetCustomerStatus(ctx context.Context, id, owner, user int64, status string) error {
	return r.after(r.SubsiteRepository.SetCustomerStatus(ctx, id, owner, user, status))
}

func (s *SubsiteService) Authorize(ctx context.Context, id, user int64, admin bool) (*Subsite, error) {
	enabled, err := s.Enabled(ctx)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, ErrSubsiteUnavailable
	}
	site, err := s.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if !admin && site.OwnerUserID != user {
		return nil, ErrSubsiteForbidden
	}
	return site, nil
}

func (s *SubsiteService) AddDomain(ctx context.Context, id, user int64, raw string) (*SubsiteDomain, error) {
	if _, err := s.Authorize(ctx, id, user, false); err != nil {
		return nil, err
	}
	d, err := NormalizeSubsiteDomain(raw)
	if err != nil {
		return nil, err
	}
	settings, err := s.settings.GetPublicSettings(ctx)
	if err != nil {
		return nil, err
	}
	if u, e := url.Parse(settings.APIBaseURL); e == nil && strings.EqualFold(u.Hostname(), d) {
		return nil, teamInvalidInput("main site domain is reserved")
	}
	b := make([]byte, 24)
	if _, err = rand.Read(b); err != nil {
		return nil, err
	}
	return s.repo.AddDomain(ctx, id, user, d, hex.EncodeToString(b))
}
func (s *SubsiteService) VerifyDomain(ctx context.Context, id, user, domainID int64) error {
	if _, err := s.Authorize(ctx, id, user, false); err != nil {
		return err
	}
	domains, err := s.repo.Domains(ctx, id)
	if err != nil {
		return err
	}
	for _, d := range domains {
		if d.ID != domainID {
			continue
		}
		_, verified, e := VerifySubsiteDomainDNS(ctx, s.dnsResolver, d.Domain, d.VerificationToken, "")
		if e != nil {
			return teamInvalidInput("DNS verification record was not found")
		}
		if verified {
			return s.repo.VerifyDomain(ctx, id, user, domainID, d.VerificationToken)
		}
	}
	return teamInvalidInput("DNS verification did not match")
}
func ValidateSubsiteBrand(s Subsite) error {
	if strings.TrimSpace(s.SiteName) == "" || len([]rune(s.SiteName)) > 100 || len([]rune(s.SiteSubtitle)) > 200 || len([]rune(s.FooterText)) > 500 {
		return teamInvalidInput("invalid branding text length")
	}
	for _, raw := range []string{s.LogoURL, s.ContactURL} {
		if raw == "" {
			continue
		}
		_, err := SanitizeSubsiteBrandURL(raw, raw == s.LogoURL)
		if err != nil {
			return teamInvalidInput("branding links must be HTTPS URLs without credentials")
		}
	}
	return nil
}

type CollaborationSettings struct {
	TeamsEnabled    bool `json:"teams_enabled"`
	SubsitesEnabled bool `json:"subsites_enabled"`
}

func (s *SubsiteService) CollaborationSettings(ctx context.Context) (CollaborationSettings, error) {
	var v CollaborationSettings
	var err error
	v.TeamsEnabled, err = s.settings.IsTeamsEnabled(ctx)
	if err != nil {
		return v, err
	}
	v.SubsitesEnabled, err = s.settings.IsSubsitesEnabled(ctx)
	return v, err
}
func (s *SubsiteService) SaveCollaborationSettings(ctx context.Context, v CollaborationSettings) error {
	return s.settings.saveCollaborationSettings(ctx, v)
}

func (s *SettingService) saveCollaborationSettings(ctx context.Context, v CollaborationSettings) error {
	if err := s.settingRepo.SetMultiple(ctx, map[string]string{
		SettingKeyTeamsEnabled: fmt.Sprint(v.TeamsEnabled),
		"subsites_enabled":     fmt.Sprint(v.SubsitesEnabled),
	}); err != nil {
		return err
	}
	s.notifyUpdate()
	return nil
}

type SubsiteLedger struct {
	Totals  AgentLedgerTotals      `json:"totals"`
	Entries []AgentUsageSettlement `json:"entries"`
}
type SubsiteLedgerReader interface {
	Ledger(context.Context, int64) (*SubsiteLedger, error)
	Settle(context.Context, int64, int64, string, time.Time, time.Time) (*AgentSettlementBatch, error)
}
