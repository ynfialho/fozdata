<p><strong>&lt;Done|Escalated&gt;.</strong> PR: &lt;link, or none&gt;. <code>scripts/check.sh</code>: &lt;result&gt;. Decisions: &lt;one line each, or none&gt;.</p>
<p><strong>Metrics</strong></p>
<pre><code>model: &lt;haiku|sonnet|opus as run&gt; (card: &lt;card model&gt;)
review_rounds: &lt;n&gt;
review_findings: &lt;n important&gt; important, &lt;n other&gt; other
ci_failures: &lt;n red CI runs before green&gt;
merge_refusals: &lt;n&gt;
resumes: &lt;n SendMessage fix rounds&gt;; fresh_developer: &lt;yes|no&gt;
escalated: &lt;no | yes: reason&gt;
files_outside_card: &lt;n&gt;
developer_tokens: &lt;sum of subagent_tokens over every developer call&gt;
developer_minutes: &lt;sum of duration_ms over every developer call, in minutes&gt;
wall_hours: &lt;from In Progress to Done&gt;</code></pre>
