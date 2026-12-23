# Project analysis progress

The controller creates one `AnalysisProgress` per delivery and shares it between issue attribution and project status resolution. Implementations must keep state for different deliveries independent. Checkpoints report completed work; waits scope blocking work that might not reach a checkpoint.
