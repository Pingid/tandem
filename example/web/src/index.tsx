/* @refresh reload */
import { render } from "@solidjs/web";

import { App } from "./app";
import { connect } from "./tandem";
import "./index.css";

const root = document.getElementById("root");
const user = new URLSearchParams(location.search).get("user") ?? "alice";

connect(user).then(() => render(() => <App user={user} />, root!));
