# MongoDB MCP setup

Use the official MongoDB MCP server in **read-only** mode, connected as the read-only Atlas database user **`divvy_ro`** (`read` role on the `divvy` database). This project uses a **Claude Code project-scoped** MCP server, not Claude Desktop.

The Atlas *writer* credential is used only by the Spark streaming job, which reads it from Secret Manager (`divvy-mongodb-uri`). Never use the writer URI for MCP.

## Configuration

The server is defined in `.mcp.json` at the repository root, which is Claude Code's project scope:

```json
{
  "mcpServers": {
    "divvy-mongodb": {
      "type": "stdio",
      "command": "npx",
      "args": ["-y", "mongodb-mcp-server@latest", "--readOnly"],
      "env": {
        "MDB_MCP_CONNECTION_STRING": "${MONGODB_READONLY_URI}"
      }
    }
  }
}
```

Claude Code expands `${MONGODB_READONLY_URI}` from your shell environment when it starts the server. The file contains no credentials and can be committed. Never replace the variable reference with a literal connection string.

## Steps

1. In Atlas, confirm the `divvy_ro` user exists with only the `read` role on `divvy`. Add your current client IP to Network Access; Cloud Shell's IP can change between sessions.
2. In the shell where you will start Claude Code, set the read-only URI without echoing it:

   ```bash
   read -r -s -p "Read-only Atlas URI (divvy_ro): " MONGODB_READONLY_URI
   echo
   export MONGODB_READONLY_URI
   ```

3. Start Claude Code from the repo root (`claude`). Approve the project-scoped `divvy-mongodb` server when prompted. Claude Code stores that approval in `.claude/settings.local.json`, which is git-ignored. Run `/mcp` to confirm the server is connected.
4. Ask Claude to inspect only aggregate data in `divvy.stations` and `divvy.station_status`, using the `divvy-analysis` skill (`.claude/skills/divvy-analysis/SKILL.md`). For live queries, use the actual current time window; never compare a new window directly with the saved cross-check. The archived numerical MCP result is independently verified in `outputs/claude_mcp_validation.json`.
5. When finished, run `unset MONGODB_READONLY_URI`.

## Notes

- `divvy.station_status` holds only the **most recent 90 minutes** of snapshots (TTL index on `snapshot_ts`). MCP answers describe that short window only. The complete history is in GCS Silver Parquet and the DuckDB outputs.
- `outputs/claude_mcp_analysis.md` is a **preliminary overnight** example: a 15-minute window around 02:30 Chicago time. It is not a full-day finding.
- `mcp/claude_desktop_config.example.json` is from an earlier Claude Desktop setup and is not used by this project.
- The connection string must never appear in this repository, the ZIP, slides or recording.

Official documentation: https://www.mongodb.com/docs/mcp-server/local-mcp/security-best-practices/
