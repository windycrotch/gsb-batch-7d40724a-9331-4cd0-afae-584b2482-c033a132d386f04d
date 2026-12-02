package mcpserver

import (
	"context"
	"net/http"
	"net/url"
	"sort"

	"github.com/attisvalentin/supacraft/internal/envref"
	"github.com/attisvalentin/supacraft/internal/handler"
	"github.com/attisvalentin/supacraft/internal/project"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// lookupEnv returns a variable visible to the project: .env in the project
// directory, overridden by the process environment.
func lookupEnv(p *project.Project, name string) string {
	return p.Env()[name]
}

// checkSecrets lists the "${NAME}" secrets the project references and which
// are set — on the central server when SUPACRAFT_SERVER is configured,
// otherwise in .env. It returns names only, never values.
func (s *server) checkSecrets(ctx context.Context) (*mcp.CallToolResult, any, error) {
	p, err := project.Load(s.opts.Dir)
	if err != nil {
		return nil, nil, err
	}

	// Central server: it holds the secrets, so ask it for the status.
	if srv := lookupEnv(p, "SUPACRAFT_SERVER"); srv != "" {
		c, _, _, err := s.centralClient()
		if err != nil {
			return nil, nil, err
		}
		var st handler.SecretsStatus
		if err := c.Do(ctx, http.MethodGet, "/admin/tenants/"+url.PathEscape(p.TenantID())+"/secrets", nil, &st); err != nil {
			return nil, nil, err
		}
		return jsonResult(map[string]any{
			"server":     srv,
			"tenant":     st.Tenant,
			"deployed":   st.Deployed,
			"referenced": st.Referenced,
			"set":        st.Set,
			"missing":    st.Missing,
			"note":       "The user sets a missing secret with `supacraft secrets set NAME --server=" + srv + "` (hidden input); never ask for the value in chat.",
		}), nil, nil
	}

	// Local project: secrets live in .env / the process environment.
	env := p.Env()
	referenced := envref.Names(p.Raw["api_settings"])
	set, missing := []string{}, []string{}
	for _, n := range referenced {
		if env[n] != "" {
			set = append(set, n)
		} else {
			missing = append(missing, n)
		}
	}
	sort.Strings(set)
	sort.Strings(missing)
	return jsonResult(map[string]any{
		"referenced": referenced,
		"set":        set,
		"missing":    missing,
		"note":       "The user sets a missing secret by adding NAME=... to the project's .env; never ask for the value in chat.",
	}), nil, nil
}
