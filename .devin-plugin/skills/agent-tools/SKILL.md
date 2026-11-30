# agent-tools

Extend agent tools and the reasoner.

- Tools: add to demo_tools() or inject via StreamingAgent(tools={...});
  tool fns take parsed-args dict, return JSON-able values.
- Tool calls in narrative: emit `[[TOOL:name {"k":"v"}]]` from the
  reason stream — args must be valid JSON inside the marker.
- Real LLM: implement TokenStream(prompt, ctx) → AsyncIterator[str]
  yielding tokens (and tool markers if the model emits them); wire via
  StreamingAgent(reason_stream=...).
- Keep token_delay=0 in tests; use small delays only for demos.
