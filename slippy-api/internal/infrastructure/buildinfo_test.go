package infrastructure

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/MyCarrier-DevOps/goLibMyCarrier/clickhouse/clickhousetest"

	ch "github.com/MyCarrier-DevOps/goLibMyCarrier/clickhouse"

	"github.com/MyCarrier-DevOps/slippy-api/internal/domain"
	"github.com/MyCarrier-DevOps/slippy-api/internal/telemetry"
)

// --- Mock SlipReader for BuildInfoReader tests ---

type buildInfoMockReader struct {
	loadFn func(ctx context.Context, id string) (*domain.Slip, error)
}

func (m *buildInfoMockReader) Load(ctx context.Context, id string) (*domain.Slip, error) {
	return m.loadFn(ctx, id)
}

func (m *buildInfoMockReader) LoadByCommit(_ context.Context, _, _ string) (*domain.Slip, error) {
	return nil, errors.New("not implemented")
}

func (m *buildInfoMockReader) LoadByCommitExact(_ context.Context, _, _ string) (*domain.Slip, error) {
	return nil, errors.New("not implemented")
}

func (m *buildInfoMockReader) FindByCommits(_ context.Context, _ string, _ []string) (*domain.Slip, string, error) {
	return nil, "", errors.New("not implemented")
}

func (m *buildInfoMockReader) FindAllByCommits(
	_ context.Context,
	_ string,
	_ []string,
) (domain.FindAllResult, error) {
	return domain.FindAllResult{}, errors.New("not implemented")
}

// --- Helper to build a test slip ---

func testSlip(correlationID, repository, branch, commitSHA string, createdAt time.Time) *domain.Slip {
	return &domain.Slip{
		CorrelationID: correlationID,
		Repository:    repository,
		Branch:        branch,
		CommitSHA:     commitSHA,
		CreatedAt:     createdAt,
	}
}

// --- computeSlipTag tests ---

func TestComputeSlipTag(t *testing.T) {
	tests := []struct {
		name     string
		slip     *domain.Slip
		expected string
	}{
		{
			name:     "nil slip returns empty",
			slip:     nil,
			expected: "",
		},
		{
			name: "empty commit SHA returns empty",
			slip: &domain.Slip{
				CommitSHA: "",
				CreatedAt: time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC),
			},
			expected: "",
		},
		{
			name: "normal case produces YY.WW.SHA7 format",
			slip: &domain.Slip{
				CommitSHA: "aef1234abcdef",
				CreatedAt: time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC), // 2026, week 9
			},
			expected: "26.09.aef1234",
		},
		{
			name: "short commit SHA (< 7 chars) used as-is",
			slip: &domain.Slip{
				CommitSHA: "abc",
				CreatedAt: time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC), // 2026, week 2
			},
			expected: "26.02.abc",
		},
		{
			name: "exactly 7 char SHA",
			slip: &domain.Slip{
				CommitSHA: "1234567",
				CreatedAt: time.Date(2025, 12, 29, 0, 0, 0, 0, time.UTC), // ISO week 1 of 2026
			},
			expected: "26.01.1234567",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := computeSlipTag(tt.slip)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// --- parseOwnerRepo tests ---

func TestParseOwnerRepo(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantOrg   string
		wantRepo  string
		wantError bool
	}{
		{
			name:     "valid owner/repo",
			input:    "MyCarrier-Engineering/MC.Example",
			wantOrg:  "MyCarrier-Engineering",
			wantRepo: "MC.Example",
		},
		{
			name:     "valid DevOps owner/repo",
			input:    "MyCarrier-DevOps/AlertManagement",
			wantOrg:  "MyCarrier-DevOps",
			wantRepo: "AlertManagement",
		},
		{
			name:      "no slash",
			input:     "just-a-repo",
			wantError: true,
		},
		{
			name:      "empty owner",
			input:     "/repo",
			wantError: true,
		},
		{
			name:      "empty repo",
			input:     "owner/",
			wantError: true,
		},
		{
			name:      "empty string",
			input:     "",
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			org, repo, err := parseOwnerRepo(tt.input)
			if tt.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantOrg, org)
				assert.Equal(t, tt.wantRepo, repo)
			}
		})
	}
}

// --- BuildInfoReader.ResolveImageTags tests ---

func TestResolveImageTags_BuildScopeAll(t *testing.T) {
	// Slip: created 2026-02-25 (week 9), commit aef1234...
	slip := testSlip("corr-001", "MyCarrier-Engineering/MC.Example", "main", "aef1234abcdef",
		time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, id string) (*domain.Slip, error) {
			assert.Equal(t, "corr-001", id)
			return slip, nil
		},
	}

	callCount := 0
	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, args ...any) (ch.Rows, error) {
			callCount++
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				// Return build_scope = "all"
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"all"}},
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				// Return two components
				return &clickhousetest.MockRows{
					NextData: []bool{true, true},
					ScanData: [][]any{
						{"api", "26.09.aef1234"},
						{"worker", "26.09.aef1234"},
					},
				}, nil
			default:
				t.Fatalf("unexpected query: %s", query)
				return nil, nil
			}
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-001")
	require.NoError(t, err)

	assert.Equal(t, domain.BuildScopeAll, result.BuildScope)
	assert.Equal(t, "26.09.aef1234", result.SlipTag)
	assert.Equal(t, 2, len(result.Tags))
	// In build_scope=all, all components get the slip tag.
	assert.Equal(t, "26.09.aef1234", result.Tags["api"])
	assert.Equal(t, "26.09.aef1234", result.Tags["worker"])
	assert.Equal(t, 2, callCount, "expected exactly 2 ClickHouse queries (repoproperties + buildinfo)")
}

func TestResolveImageTags_BuildScopeModified(t *testing.T) {
	slip := testSlip("corr-002", "MyCarrier-DevOps/AlertManagement", "feature1", "b5678efabc",
		time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, id string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, args ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				// Verify parameterized query: repoName, org
				assert.Equal(t, "AlertManagement", args[0])
				assert.Equal(t, "MyCarrier-DevOps", args[1])
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"modified"}},
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				assert.Equal(t, "corr-002", args[0])
				// Different tags per component (modified scenario)
				return &clickhousetest.MockRows{
					NextData: []bool{true, true},
					ScanData: [][]any{
						{"my_component", "26.09.aef1234"},
						{"my_other_component", "26.03.a4241ce"},
					},
				}, nil
			default:
				t.Fatalf("unexpected query: %s", query)
				return nil, nil
			}
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-002")
	require.NoError(t, err)

	assert.Equal(t, domain.BuildScopeModified, result.BuildScope)
	assert.Equal(t, "26.09.b5678ef", result.SlipTag)
	assert.Equal(t, 2, len(result.Tags))
	// In build_scope=modified, each component carries its actual tag.
	assert.Equal(t, "26.09.aef1234", result.Tags["my_component"])
	assert.Equal(t, "26.03.a4241ce", result.Tags["my_other_component"])
}

func TestResolveImageTags_SlipNotFound(t *testing.T) {
	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return nil, errors.New("slip not found")
		},
	}

	session := &clickhousetest.MockSession{}
	bir := NewBuildInfoReader(session, reader)

	result, err := bir.ResolveImageTags(context.Background(), "no-such-id")
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "slip not found")
}

func TestResolveImageTags_InvalidRepository(t *testing.T) {
	slip := testSlip("corr-bad", "invalid-repo-no-slash", "main", "abc1234",
		time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{}
	bir := NewBuildInfoReader(session, reader)

	result, err := bir.ResolveImageTags(context.Background(), "corr-bad")
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "invalid repository format")
}

func TestResolveImageTags_NoBuildInfoRows(t *testing.T) {
	slip := testSlip("corr-004", "MyCarrier-Engineering/MC.Empty", "main", "aaa1111bbb",
		time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, args ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"all"}},
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				// No rows
				return &clickhousetest.MockRows{
					NextData: []bool{},
				}, nil
			default:
				return nil, errors.New("unexpected query")
			}
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-004")
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "no ci.buildinfo rows found")
}

func TestResolveImageTags_BuildInfoQueryError(t *testing.T) {
	slip := testSlip("corr-005", "MyCarrier-Engineering/MC.Fail", "main", "bbb2222ccc",
		time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, args ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"all"}},
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				return nil, errors.New("clickhouse connection lost")
			default:
				return nil, errors.New("unexpected query")
			}
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-005")
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "failed to query ci.buildinfo")
}

// TestResolveImageTags_RepoPropertiesCloseError exercises queryBuildScope's
// deferred Close error path. The happy path returns "all", then close fails,
// and the deferred block overrides err. The caller (ResolveImageTags) treats
// this as a non-fatal fallback.
func TestResolveImageTags_RepoPropertiesCloseError(t *testing.T) {
	slip := testSlip("corr-close-err", "MyCarrier-Engineering/MC.Svc", "main", "abc1234",
		time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, _ ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				return &clickhousetest.MockRows{
					NextData: []bool{},
					CloseErr: errors.New("close failure"),
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"svc", "26.09.abc1234"}},
				}, nil
			}
			return nil, errors.New("unexpected query")
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-close-err")
	require.NoError(t, err)
	assert.Equal(t, domain.BuildScopeAll, result.BuildScope)
}

// TestResolveImageTags_BuildInfoScanError exercises queryBuildInfo's Scan error path.
// This error propagates — ResolveImageTags fails.
func TestResolveImageTags_BuildInfoScanError(t *testing.T) {
	slip := testSlip("corr-bi-scan", "MyCarrier-Engineering/MC.Svc", "main", "abc1234",
		time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, _ ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"all"}},
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanErr:  errors.New("scan failure"),
				}, nil
			}
			return nil, errors.New("unexpected query")
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-bi-scan")
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "failed to scan ci.buildinfo row")
}

// TestResolveImageTags_BuildInfoRowsErr exercises queryBuildInfo's rows.Err path.
func TestResolveImageTags_BuildInfoRowsErr(t *testing.T) {
	slip := testSlip("corr-bi-rows", "MyCarrier-Engineering/MC.Svc", "main", "abc1234",
		time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, _ ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"all"}},
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				return &clickhousetest.MockRows{
					NextData: []bool{},
					ErrErr:   errors.New("rows iteration failure"),
				}, nil
			}
			return nil, errors.New("unexpected query")
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-bi-rows")
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "error iterating ci.buildinfo rows")
}

// TestResolveImageTags_BuildInfoCloseError exercises queryBuildInfo's deferred
// Close error path. Normally the no-rows case returns errNoBuildInfoRows, which
// is already non-nil — so the close error is suppressed. This test covers the
// specific case where the data phase returns a non-empty result: the named
// return `err` starts nil, the happy path `return result, nil` fires, then the
// deferred Close overrides err to the close error.
func TestResolveImageTags_BuildInfoCloseError(t *testing.T) {
	slip := testSlip("corr-bi-close", "MyCarrier-Engineering/MC.Svc", "main", "abc1234",
		time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))

	reader := &buildInfoMockReader{
		loadFn: func(_ context.Context, _ string) (*domain.Slip, error) {
			return slip, nil
		},
	}

	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, _ ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"all"}},
				}, nil
			case strings.Contains(query, "ci.buildinfo"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"svc", "26.09.abc1234"}},
					CloseErr: errors.New("close failure"),
				}, nil
			}
			return nil, errors.New("unexpected query")
		},
	}

	bir := NewBuildInfoReader(session, reader)
	result, err := bir.ResolveImageTags(context.Background(), "corr-bi-close")
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "failed to close rows")
}

// --- build_scope fallback visibility (DEVOPS-184) ---

// fallbackSession answers the ci.repoproperties query with repoProps and the
// ci.buildinfo query with one built component.
func fallbackSession(repoProps func() (ch.Rows, error)) *clickhousetest.MockSession {
	return &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, _ ...any) (ch.Rows, error) {
			switch {
			case strings.Contains(query, "ci.repoproperties"):
				return repoProps()
			case strings.Contains(query, "ci.buildinfo"):
				return &clickhousetest.MockRows{
					NextData: []bool{true},
					ScanData: [][]any{{"api", "26.09.abc1234"}},
				}, nil
			}
			return nil, errors.New("unexpected query")
		},
	}
}

// captureSlog routes the default slog logger into a buffer for one test.
func captureSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

// resolveSpan returns the buildinfo.ResolveImageTags span from the recorder.
func resolveSpan(t *testing.T, spans []sdktrace.ReadOnlySpan) sdktrace.ReadOnlySpan {
	t.Helper()
	for _, s := range spans {
		if s.Name() == "buildinfo.ResolveImageTags" {
			return s
		}
	}
	t.Fatalf("span buildinfo.ResolveImageTags not recorded")
	return nil
}

func attrValue(attrs []attribute.KeyValue, key string) (attribute.Value, bool) {
	for _, a := range attrs {
		if string(a.Key) == key {
			return a.Value, true
		}
	}
	return attribute.Value{}, false
}

// Every case that cannot resolve build_scope keeps answering "all" — the
// MyCarrier-Engineering default, so failing would only block their prod gate —
// but it must say so: a warning log, a span attribute and a span event that
// name the repository and the reason.
func TestResolveImageTags_BuildScopeFallbackIsVisible(t *testing.T) {
	cases := []struct {
		name       string
		repoProps  func() (ch.Rows, error)
		wantReason string
	}{
		{
			name:       "query error",
			repoProps:  func() (ch.Rows, error) { return nil, errors.New("connection timeout") },
			wantReason: "connection timeout",
		},
		{
			name: "scan error",
			repoProps: func() (ch.Rows, error) {
				return &clickhousetest.MockRows{NextData: []bool{true}, ScanErr: errors.New("scan failure")}, nil
			},
			wantReason: "scan failure",
		},
		{
			name: "rows error",
			repoProps: func() (ch.Rows, error) {
				return &clickhousetest.MockRows{NextData: []bool{false}, ErrErr: errors.New("iteration failure")}, nil
			},
			wantReason: "iteration failure",
		},
		{
			name:       "no row",
			repoProps:  func() (ch.Rows, error) { return &clickhousetest.MockRows{NextData: []bool{}}, nil },
			wantReason: "no ci.repoproperties row",
		},
		{
			name: "NULL or empty value",
			repoProps: func() (ch.Rows, error) {
				return &clickhousetest.MockRows{NextData: []bool{true}, ScanData: [][]any{{""}}}, nil
			},
			wantReason: "build_scope is empty or NULL",
		},
		{
			name: "unknown value",
			repoProps: func() (ch.Rows, error) {
				return &clickhousetest.MockRows{NextData: []bool{true}, ScanData: [][]any{{"everything"}}}, nil
			},
			wantReason: `unknown build_scope "everything"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder, cleanup := telemetry.SetupTestTracing()
			defer cleanup()
			logs := captureSlog(t)

			slip := testSlip("corr-fb", "MyCarrier-Engineering/MC.Svc", "main", "abc1234def",
				time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))
			reader := &buildInfoMockReader{
				loadFn: func(_ context.Context, _ string) (*domain.Slip, error) { return slip, nil },
			}

			bir := NewBuildInfoReader(fallbackSession(tc.repoProps), reader)
			result, err := bir.ResolveImageTags(context.Background(), "corr-fb")
			require.NoError(t, err)
			assert.Equal(t, domain.BuildScopeAll, result.BuildScope)
			assert.Equal(t, "26.09.abc1234", result.Tags["api"])

			span := resolveSpan(t, recorder.Ended())
			fallback, ok := attrValue(span.Attributes(), "image_tag.build_scope_fallback")
			require.True(t, ok, "span attribute image_tag.build_scope_fallback missing")
			assert.True(t, fallback.AsBool())

			var reason string
			for _, ev := range span.Events() {
				if ev.Name == "build_scope defaulted to 'all'" {
					v, _ := attrValue(ev.Attributes, "image_tag.build_scope_fallback_reason")
					reason = v.AsString()
				}
			}
			assert.Contains(t, reason, tc.wantReason, "span event reason")

			// The text handler escapes quotes inside the quoted reason value.
			out := strings.ReplaceAll(logs.String(), `\"`, `"`)
			assert.Contains(t, out, "level=WARN")
			assert.Contains(t, out, "repository=MyCarrier-Engineering/MC.Svc")
			assert.Contains(t, out, tc.wantReason)
		})
	}
}

// A build_scope read from ci.repoproperties is not a fallback: no attribute,
// no event, no warning.
func TestResolveImageTags_ConfiguredBuildScopeIsNotAFallback(t *testing.T) {
	for _, scope := range []string{domain.BuildScopeAll, domain.BuildScopeModified} {
		t.Run(scope, func(t *testing.T) {
			recorder, cleanup := telemetry.SetupTestTracing()
			defer cleanup()
			logs := captureSlog(t)

			slip := testSlip("corr-ok", "MyCarrier-Engineering/MC.Svc", "main", "abc1234def",
				time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC))
			reader := &buildInfoMockReader{
				loadFn: func(_ context.Context, _ string) (*domain.Slip, error) { return slip, nil },
			}
			session := fallbackSession(func() (ch.Rows, error) {
				return &clickhousetest.MockRows{NextData: []bool{true}, ScanData: [][]any{{scope}}}, nil
			})

			result, err := NewBuildInfoReader(session, reader).ResolveImageTags(context.Background(), "corr-ok")
			require.NoError(t, err)
			assert.Equal(t, scope, result.BuildScope)

			span := resolveSpan(t, recorder.Ended())
			_, ok := attrValue(span.Attributes(), "image_tag.build_scope_fallback")
			assert.False(t, ok, "no fallback attribute expected")
			for _, ev := range span.Events() {
				assert.NotEqual(t, "build_scope defaulted to 'all'", ev.Name)
			}
			assert.NotContains(t, logs.String(), "level=WARN")
		})
	}
}

// Guards the ifNull that keeps a NULL build_scope from failing the scan.
func TestQueryBuildScope_MapsNullToEmpty(t *testing.T) {
	var got string
	session := &clickhousetest.MockSession{
		QueryWithArgsFunc: func(_ context.Context, query string, _ ...any) (ch.Rows, error) {
			got = query
			return &clickhousetest.MockRows{NextData: []bool{}}, nil
		},
	}
	bir := NewBuildInfoReader(session, &buildInfoMockReader{})
	_, _ = bir.queryBuildScope(context.Background(), "MyCarrier-Engineering", "MC.Svc")
	assert.Contains(t, got, "ifNull(build_scope, '')")
}
