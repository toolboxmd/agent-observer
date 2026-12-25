"""Observer tests never read this machine's AgentsMD release history."""
import os

os.environ["AGENT_OBSERVER_AGENTSMD_REPO"] = os.path.join(os.sep, "nonexistent", "agentsmd")
