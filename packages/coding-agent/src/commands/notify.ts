/**
 * Configure Telegram notifications.
 */
import { Args, Command, Flags } from "@gajae-code/utils/cli";
import { runNotifyCommand, type NotifyAction, type NotifyCommandArgs } from "../cli/notify-cli";
import { initTheme } from "../modes/theme/theme";

const ACTIONS: NotifyAction[] = ["setup", "status", "daemon-internal"];

export default class Notify extends Command {
	static description = "Configure Telegram notifications";

	static args = {
		action: Args.string({
			description: "Notify action",
			required: false,
			options: ACTIONS,
		}),
		extra: Args.string({
			description: "Additional internal args",
			required: false,
			multiple: true,
		}),
	};

	static flags = {
		smoke: Flags.boolean({ description: "Run hidden daemon smoke" }),
	};

	async run(): Promise<void> {
		const { args, flags } = await this.parse(Notify);
		const action = (args.action ?? "status") as NotifyAction;
		const extra = Array.isArray(args.extra) ? args.extra : args.extra ? [args.extra] : [];
		const rawArgs = flags.smoke ? ["--smoke", ...extra] : extra;

		const cmd: NotifyCommandArgs = {
			action,
			smoke: flags.smoke,
			rawArgs,
		};

		await initTheme();
		await runNotifyCommand(cmd);
	}
}
