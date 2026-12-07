# Recording checklist

Use the final `presentation/Divvy_Final_Presentation.pptx` and its speaker notes. See `presentation/speaker_script.md` for the full script and demo commands.

- [ ] Confirm final frozen results are present in `outputs/`, and original Silver batches 0–90 are available locally if running the Q2 query.
- [ ] Verify Cloud Scheduler and latest Bronze objects; keep Dataproc stopped unless a new live streaming demonstration is specifically needed.
- [ ] Confirm the read-only MongoDB MCP server is connected before recording. Never expose credentials. Status documents may have expired under the 90-minute TTL.
- [ ] Explain the business problem, data sources, architecture, data model, EDA decisions, SQL findings, recovery and verification.
- [ ] Demo a recent Bronze object, original Q2 SQL over frozen Silver, and read-only MCP metadata counts; distinguish live results from archived validation evidence.
- [ ] Show the saved SQL/MQL and Claude validation results, including the historical windows. Do not re-run expired historical windows against Atlas.
- [ ] Finish with recommendations, limitations and a brief repository walkthrough.
- [ ] Record approximately 10 minutes. No keys, tokens, passwords, connection strings or raw trip-level data.
- [ ] Submit GitHub link, final ZIP including the slides, and MP4/Zoom recording. Clean up cloud resources only after the submission and recording are verified.
