package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/servertiming"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// Keep the tuple order identical for direct reads and admission. Inactive
// registrations still participate in pinning, but never need either secret.
const (
	authConnectionMetadata = `id::text,account_id,kind,label,status,issuer,client_id,subject,identity_verified,workspace,resource,audience,scopes,capabilities,host_id,`
	authConnectionState    = `,revision,preferred,cooldown_until,refresh_state,refresh_attempt_id,`
	authConnectionLease    = `,lease_owner,lease_epoch`
	authConnectionColumns  = authConnectionMetadata + "credentials_ciphertext" + authConnectionState + "refresh_candidate_ciphertext" + authConnectionLease
	authAdmissionColumns   = authConnectionMetadata + "CASE WHEN c.status='active' THEN c.credentials_ciphertext ELSE '' END" +
		authConnectionState + "CASE WHEN c.status='active' THEN c.refresh_candidate_ciphertext ELSE '' END" + authConnectionLease
)

func scanAuthConnection(row interface{ Scan(...any) error }) (*service.OpenAIAuthConnection, error) {
	c := new(service.OpenAIAuthConnection)
	var scopes, capabilities []byte
	err := row.Scan(&c.ID, &c.AccountID, &c.Kind, &c.Label, &c.Status, &c.Issuer, &c.ClientID, &c.Subject, &c.IdentityVerified, &c.Workspace, &c.Resource, &c.Audience, &scopes, &capabilities, &c.HostID, &c.CredentialsCiphertext, &c.Revision, &c.Preferred, &c.CooldownUntil, &c.RefreshState, &c.RefreshAttemptID, &c.RefreshCandidateCiphertext, &c.LeaseOwner, &c.LeaseEpoch)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(scopes, &c.Scopes); err != nil {
		return nil, err
	}
	if err = json.Unmarshal(capabilities, &c.Capabilities); err != nil {
		return nil, err
	}
	return c, nil
}

// Admission and direct reads share both the column list and typed scan
// destinations. Preserve JSONB arrays as raw bytes for scanAuthConnection.
type authConnectionTuple []json.RawMessage

func (row authConnectionTuple) Scan(dest ...any) error {
	if len(row) != len(dest) {
		return errors.New("invalid authorization connection projection")
	}
	for i, v := range row {
		if raw, ok := dest[i].(*[]byte); ok {
			*raw = v
		} else if err := json.Unmarshal(v, dest[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *openAIOAuthReauthRepository) GetAuthConnection(ctx context.Context, accountID int64, id string) (*service.OpenAIAuthConnection, error) {
	rows, err := r.authReader(ctx).QueryContext(ctx, "SELECT "+authConnectionColumns+" FROM openai_auth_connections WHERE account_id=$1 AND id=$2", accountID, id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, infraerrors.NotFound("OPENAI_CONNECTION_NOT_FOUND", "Authorization connection not found")
	}
	return scanAuthConnection(rows)
}

// Check the scheduled row and a shadow parent's credential usability. The
// parent's global limits and scheduling switch remain independent of the child.
const authEgressEligible = `a.id=$1 AND a.deleted_at IS NULL AND a.status='active' AND a.schedulable
	AND (NOT a.auto_pause_on_expired OR a.expires_at IS NULL OR a.expires_at > clock_timestamp())
	AND (a.overload_until IS NULL OR a.overload_until <= clock_timestamp())
	AND (a.rate_limit_reset_at IS NULL OR a.rate_limit_reset_at <= clock_timestamp())
	AND (a.temp_unschedulable_until IS NULL OR a.temp_unschedulable_until <= clock_timestamp())
	AND NOT EXISTS (SELECT 1 FROM account_performance_monitors m WHERE m.account_id=a.id AND m.paused)
	AND NOT EXISTS (SELECT 1 FROM ai_ops_controls o WHERE o.account_id=a.id AND o.ai_paused)
	AND (a.parent_account_id IS NULL OR EXISTS (
		SELECT 1 FROM accounts parent WHERE parent.id=a.parent_account_id
		AND parent.deleted_at IS NULL AND parent.parent_account_id IS NULL
		AND parent.platform='openai' AND parent.type='oauth' AND parent.status='active'
		AND (NOT parent.auto_pause_on_expired OR parent.expires_at IS NULL OR parent.expires_at>clock_timestamp())
		AND (parent.temp_unschedulable_until IS NULL OR parent.temp_unschedulable_until<=clock_timestamp())
	))`

// The final physical-send check is a primary read, not a cacheable grant.
// Only already waiting, unscoped sends to the same legacy account can share
// its exact SQL statement. A retry which arrives after the read started must
// observe a newer statement. Transactional/observer and managed grants keep
// their original path. A verdict, not a mutable application error, is shared.
func (r *openAIOAuthReauthRepository) CheckLegacyAuthConnectionEgress(ctx context.Context, accountID int64) error {
	reader := r.authReader(ctx)
	_, scoped := service.ObserverGroupIDs(ctx)
	if r.db == nil || reader != r.db || dbent.TxFromContext(ctx) != nil || scoped || servertiming.Active(ctx) {
		return checkLegacyAuthConnectionEgress(ctx, reader, accountID)
	}
	verdict, err := r.legacyEgress.read(ctx, accountID, func(read context.Context) (legacyEgressDecision, error) {
		return readLegacyAuthConnectionEgress(read, r.db, accountID)
	})
	if err != nil {
		return err
	}
	return verdict.err()
}

type legacyEgressDecision uint8

const (
	legacyEgressIneligible legacyEgressDecision = iota
	legacyEgressAllowed
	legacyEgressManaged
)

func (v legacyEgressDecision) err() error {
	switch v {
	case legacyEgressAllowed:
		return nil
	case legacyEgressManaged:
		return infraerrors.Conflict("OPENAI_CONNECTION_SELECTION_CHANGED", "Account authorization selection changed; retry with the current connection")
	default:
		return &service.OpenAITurnAdmissionError{Reason: "account_ineligible"}
	}
}

func checkLegacyAuthConnectionEgress(ctx context.Context, reader sqlQueryer, accountID int64) error {
	verdict, err := readLegacyAuthConnectionEgress(ctx, reader, accountID)
	if err != nil {
		return err
	}
	return verdict.err()
}

func readLegacyAuthConnectionEgress(ctx context.Context, reader sqlQueryer, accountID int64) (legacyEgressDecision, error) {
	var managed bool
	err := scanSingleRow(ctx, reader, `SELECT EXISTS(SELECT 1 FROM openai_auth_connection_policies p WHERE p.account_id IN (a.id,a.parent_account_id) AND p.enabled)
		FROM accounts a WHERE `+authEgressEligible, []any{accountID}, &managed)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return legacyEgressIneligible, nil
	case err != nil:
		return legacyEgressIneligible, err
	case managed:
		return legacyEgressManaged, nil
	default:
		return legacyEgressAllowed, nil
	}
}

func (r *openAIOAuthReauthRepository) ValidateManagedAuthConnectionSend(ctx context.Context, accountID int64, id string, revision int64) error {
	return validateManagedAuthConnectionSend(ctx, r.authReader(ctx), accountID, id, revision)
}

func validateManagedAuthConnectionSend(ctx context.Context, reader sqlQueryer, accountID int64, id string, revision int64) error {
	var managed, parentValid, found, valid bool
	err := scanSingleRow(ctx, reader, `SELECT
		EXISTS (SELECT 1 FROM openai_auth_connection_policies p WHERE p.account_id=$1 AND p.enabled),
		a.platform='openai' AND a.parent_account_id IS NULL AND a.type IN ('oauth','apikey'),
		c.id IS NOT NULL,
		COALESCE(c.revision=$3 AND c.status='active' AND c.refresh_state IN ('','idle')
			AND jsonb_array_length(c.capabilities)>0
			AND (c.cooldown_until IS NULL OR c.cooldown_until<=clock_timestamp()),false)
		FROM accounts a LEFT JOIN openai_auth_connections c ON c.account_id=a.id AND c.id=$2
		WHERE `+authEgressEligible, []any{accountID, id, revision}, &managed, &parentValid, &found, &valid)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return &service.OpenAITurnAdmissionError{Reason: "account_ineligible"}
	case err != nil:
		return err
	case !managed:
		return infraerrors.Conflict("OPENAI_CONNECTION_SELECTION_CHANGED", "Managed routing was disabled; start a new request")
	case !parentValid:
		return infraerrors.BadRequest("OPENAI_CONNECTION_ACCOUNT_INVALID", "Connections require an OpenAI parent account")
	case !found:
		return infraerrors.NotFound("OPENAI_CONNECTION_NOT_FOUND", "Authorization connection not found")
	case !valid:
		return infraerrors.Conflict("OPENAI_CONNECTION_CHANGED", "Connection changed; reload before retrying")
	default:
		return nil
	}
}

// A fixed transaction snapshot cannot see a later policy edit or registration
// revocation. The committed veto always reads this repository's primary pool.
func (r *openAIOAuthReauthRepository) CheckCommittedAuthConnectionEgress(ctx context.Context, accountID int64, id string, revision int64) error {
	if r.db == nil || (r.authReader(ctx) != r.db && r.db.Stats().MaxOpenConnections == 1) {
		return errors.New("independent authorization read unavailable")
	}
	read, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return checkAuthConnectionEgress(read, r.db, accountID, id, revision)
}

func checkAuthConnectionEgress(ctx context.Context, reader sqlQueryer, accountID int64, id string, revision int64) error {
	if id == "" {
		return checkLegacyAuthConnectionEgress(ctx, reader, accountID)
	}
	return validateManagedAuthConnectionSend(ctx, reader, accountID, id, revision)
}

func (r *openAIOAuthReauthRepository) ListAuthConnections(ctx context.Context, id int64) ([]*service.OpenAIAuthConnection, error) {
	rows, err := r.authReader(ctx).QueryContext(ctx, `SELECT `+authConnectionColumns+` FROM openai_auth_connections WHERE account_id=$1 ORDER BY created_at,id`, id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := []*service.OpenAIAuthConnection{}
	for rows.Next() {
		c, e := scanAuthConnection(rows)
		if e != nil {
			return nil, e
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (r *openAIOAuthReauthRepository) CreateAuthConnection(ctx context.Context, c *service.OpenAIAuthConnection) error {
	scopes, err := json.Marshal(c.Scopes)
	if err != nil {
		return err
	}
	caps, err := json.Marshal(c.Capabilities)
	if err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var locked int64
	if err = tx.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id=$1 AND deleted_at IS NULL FOR UPDATE`, c.AccountID).Scan(&locked); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO openai_auth_connections(id,account_id,kind,label,status,issuer,client_id,subject,identity_verified,workspace,resource,audience,scopes,capabilities,host_id,credentials_ciphertext)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`, c.ID, c.AccountID, c.Kind, c.Label, c.Status, c.Issuer, c.ClientID, c.Subject, c.IdentityVerified, c.Workspace, c.Resource, c.Audience, string(scopes), string(caps), c.HostID, c.CredentialsCiphertext)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (r *openAIOAuthReauthRepository) CASAuthConnection(ctx context.Context, c *service.OpenAIAuthConnection, revision int64) (bool, error) {
	scopes, err := json.Marshal(c.Scopes)
	if err != nil {
		return false, err
	}
	caps, err := json.Marshal(c.Capabilities)
	if err != nil {
		return false, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	var locked int64
	if err = tx.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id=$1 AND deleted_at IS NULL FOR UPDATE`, c.AccountID).Scan(&locked); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE openai_auth_connections SET status=$4,issuer=$5,client_id=$6,subject=$7,identity_verified=$8,workspace=$9,resource=$10,audience=$11,scopes=$12,capabilities=$13,host_id=$14,credentials_ciphertext=$15,cooldown_until=$16,refresh_state=CASE WHEN $17 THEN 'idle' ELSE refresh_state END,
    refresh_attempt_id=CASE WHEN $17 THEN '' ELSE refresh_attempt_id END,
    refresh_candidate_ciphertext=CASE WHEN $17 THEN '' ELSE refresh_candidate_ciphertext END,revision=revision+1,updated_at=NOW()
    WHERE account_id=$1 AND id=$2 AND revision=$3 AND lease_epoch=$19
    AND (($18='' AND (lease_owner='' OR lease_until<=clock_timestamp())) OR ($18<>'' AND lease_owner=$18 AND lease_until>clock_timestamp()))`, c.AccountID, c.ID, revision, c.Status, c.Issuer, c.ClientID, c.Subject, c.IdentityVerified, c.Workspace, c.Resource, c.Audience, string(scopes), string(caps), c.HostID, c.CredentialsCiphertext, c.CooldownUntil, c.ResetRefresh, c.LeaseOwner, c.LeaseEpoch)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if n != 1 {
		return false, nil
	}
	return true, tx.Commit()
}

func (r *openAIOAuthReauthRepository) SelectAuthConnection(ctx context.Context, accountID int64, id string, revision int64) (bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	var locked int64
	if err = tx.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id=$1 AND deleted_at IS NULL FOR UPDATE`, accountID).Scan(&locked); err != nil {
		return false, err
	}
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT status='active' AND jsonb_array_length(capabilities)>0 FROM openai_auth_connections WHERE account_id=$1 AND id=$2 AND revision=$3 FOR UPDATE`, accountID, id, revision).Scan(&valid)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !valid {
		return false, nil
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO openai_auth_connection_policies(account_id,enabled) VALUES($1,true) ON CONFLICT(account_id) DO UPDATE SET enabled=true`, accountID); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE openai_auth_connections SET preferred=false WHERE account_id=$1 AND preferred AND id<>$2`, accountID, id); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE openai_auth_connections SET preferred=true,updated_at=NOW() WHERE account_id=$1 AND id=$2`, accountID, id); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (r *openAIOAuthReauthRepository) AcquireAuthConnectionLease(ctx context.Context, accountID int64, id, owner string) (bool, error) {
	proof, err := r.AcquireAuthConnectionLeaseProof(ctx, accountID, id, owner)
	return proof != nil, err
}
func (r *openAIOAuthReauthRepository) AcquireAuthConnectionLeaseProof(ctx context.Context, accountID int64, id, owner string) (*service.OpenAIAuthConnectionLease, error) {
	proof := &service.OpenAIAuthConnectionLease{Owner: owner}
	err := r.db.QueryRowContext(ctx, `UPDATE openai_auth_connections SET lease_owner=$3,lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+INTERVAL '60 seconds' WHERE account_id=$1 AND id=$2 AND (lease_until IS NULL OR lease_until<clock_timestamp()) RETURNING lease_epoch`, accountID, id, owner).Scan(&proof.Epoch)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return proof, nil
}
func (r *openAIOAuthReauthRepository) ReleaseAuthConnectionLease(ctx context.Context, accountID int64, id, owner string) error {
	_, err := r.db.ExecContext(ctx, `UPDATE openai_auth_connections SET lease_owner='',lease_until=NULL WHERE account_id=$1 AND id=$2 AND lease_owner=$3`, accountID, id, owner)
	return err
}

func (r *openAIOAuthReauthRepository) UseLegacyAuthConnections(ctx context.Context, accountID int64) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var id int64
	if err = tx.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id=$1 AND deleted_at IS NULL FOR UPDATE`, accountID).Scan(&id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM openai_auth_connection_policies WHERE account_id=$1`, accountID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE openai_auth_connections SET preferred=false WHERE account_id=$1`, accountID); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *openAIOAuthReauthRepository) AuthConnectionsManaged(ctx context.Context, accountID int64) (bool, error) {
	var managed bool
	err := scanSingleRow(ctx, r.authReader(ctx), `SELECT EXISTS(SELECT 1 FROM openai_auth_connection_policies WHERE account_id=$1 AND enabled)`, []any{accountID}, &managed)
	return managed, err
}
