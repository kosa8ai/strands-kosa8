"""kosa8 Cloud microVM sandboxes for Strands Agents.

``Kosa8Sandbox`` implements the Strands :class:`~strands.sandbox.Sandbox` interface on kosa8 Cloud:
pass it to ``Agent(sandbox=...)`` and the agent's ``sandbox_shell`` and ``sandbox_file_editor`` tools
run in a sealed kosa8 microVM instead of on your machine.
"""

from ._sandbox import Kosa8Sandbox

__version__ = "0.1.0"

__all__ = ["Kosa8Sandbox", "__version__"]
