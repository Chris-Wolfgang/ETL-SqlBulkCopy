type: fix

A load whose token is cancelled as its source ends now throws `OperationCanceledException` and no longer runs the post-action. Before, a source that ended quietly on cancellation let `PostAction.CustomAction` run on a partial load.
