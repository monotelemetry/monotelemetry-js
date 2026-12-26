const mtel = require("@monotelemetry/node");

mtel.init("comments", new mtel.TerminalSink({ showSource: true }));
mtel.scope({ user_id: "U7", post_id: "P42", comment_id: "C9" }).run(() => {
  mtel.event("comment.posted", { characters: 128, mentions: 2 });
});
