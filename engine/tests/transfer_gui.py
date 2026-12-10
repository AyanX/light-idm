"""Test FileTransfer across the internet or on a local network using the Rust CLI."""

import os
from pathlib import Path
from queue import Empty, SimpleQueue
import signal
import subprocess
from threading import Thread
import tkinter as tk
from tkinter import filedialog, messagebox, ttk
from tkinter.scrolledtext import ScrolledText


ENGINE = Path(__file__).resolve().parents[1]


class CliProcess:
    def __init__(self, binary, *args):
        self.process = subprocess.Popen(
            [binary, *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            start_new_session=True,
        )
        self.events = SimpleQueue()
        self.stopping = False
        Thread(target=self.read_output, daemon=True).start()

    def read_output(self):
        with self.process.stdout as stream:
            for line in stream:
                self.events.put(line.rstrip("\r\n"))
        self.events.put(self.process.wait())

    def write(self, *lines):
        try:
            self.process.stdin.write("\n".join(lines) + "\n")
            self.process.stdin.flush()
            return True
        except (OSError, ValueError):
            return False

    def stop(self):
        if not self.stopping:
            self.stopping = True
            self.process.send_signal(signal.SIGINT)


class TransferGui:
    def __init__(self, root):
        self.root = root
        self.processes = {}
        self.requests = {}
        self.awaiting_save = False
        self.closing = False

        self.source = tk.StringVar(root)
        self.limit = tk.StringVar(root, "1")
        self.share_invite = tk.StringVar(root)
        self.join_invite = tk.StringVar(root)
        self.name = tk.StringVar(root, "Receiver")
        self.destination = tk.StringVar(root)
        self.matching_code = tk.StringVar(root, "—")
        self.connection = tk.StringVar(root, "Internet")

        root.title("FileTransfer test")
        root.minsize(430, 425)
        options = ttk.Frame(root)
        options.pack(fill="x", padx=10, pady=(10, 0))
        ttk.Label(options, text="Connection").pack(side="left", padx=(0, 8))
        self.connection_input = ttk.Combobox(
            options, textvariable=self.connection, values=("Internet", "Local Wi-Fi"),
            state="readonly", width=14,
        )
        self.connection_input.pack(side="left")
        tabs = ttk.Notebook(root)
        tabs.pack(fill="both", expand=True, padx=10, pady=10)
        self.build_sender(tabs)
        self.build_receiver(tabs)
        self.update_controls()
        root.protocol("WM_DELETE_WINDOW", self.close)
        root.after(50, self.poll_output)

    def build_sender(self, tabs):
        panel = self.panel(tabs, "Send")
        source, browse = self.file_field(panel, 0, "File", self.source)
        ttk.Label(panel, text="Max recipients").grid(row=1, column=0, sticky="w")
        limit = ttk.Spinbox(panel, from_=1, to=5, textvariable=self.limit, width=4)
        limit.grid(row=1, column=1, sticky="w", pady=4)
        self.send_inputs = (source, browse, limit)
        self.start_share, self.cancel_share = self.buttons(
            panel,
            2,
            ("Start share", self.start_sender),
            ("Cancel share", lambda: self.stop("send")),
        )
        invite = self.entry(panel, 3, "Invite", self.share_invite)
        invite.configure(state="readonly")
        self.copy_invite = ttk.Button(panel, text="Copy", command=self.copy_share_invite)
        self.copy_invite.grid(row=3, column=2, sticky="ew", padx=(8, 0), pady=4)

        ttk.Label(panel, text="Join requests").grid(row=4, column=0, sticky="w")
        self.request = ttk.Combobox(panel, state="readonly")
        self.request.grid(row=4, column=1, columnspan=2, sticky="ew", pady=4)
        self.request.bind("<<ComboboxSelected>>", lambda event: self.update_controls())
        self.approve, self.decline = self.buttons(
            panel,
            5,
            ("Approve", lambda: self.answer_join("approve")),
            ("Decline", lambda: self.answer_join("decline")),
        )
        self.sender_log = self.log_widget(panel)

    def build_receiver(self, tabs):
        panel = self.panel(tabs, "Receive")
        invite = self.entry(panel, 0, "Invite", self.join_invite)
        self.paste_invite = ttk.Button(panel, text="Paste", command=self.paste_join_invite)
        self.paste_invite.grid(row=0, column=2, sticky="ew", padx=(8, 0), pady=4)
        name = self.entry(panel, 1, "Display name", self.name, span=2)
        destination, browse = self.file_field(panel, 2, "Save to", self.destination, save=True)
        self.receive_inputs = (invite, self.paste_invite, name, destination, browse)
        self.join_share, self.cancel_download = self.buttons(
            panel,
            3,
            ("Join share", self.start_receiver),
            ("Cancel", lambda: self.stop("receive")),
        )
        ttk.Label(panel, text="Matching code").grid(row=4, column=0, sticky="w")
        ttk.Label(panel, textvariable=self.matching_code, font="TkFixedFont").grid(
            row=4, column=1, sticky="w", pady=4
        )
        self.save_file, self.decline_file = self.buttons(
            panel,
            5,
            ("Accept and save", lambda: self.answer_offer("y")),
            ("Decline", lambda: self.answer_offer("n")),
        )
        self.receiver_log = self.log_widget(panel)

    def panel(self, tabs, title):
        panel = ttk.Frame(tabs, padding=12)
        tabs.add(panel, text=title)
        panel.columnconfigure(1, weight=1)
        panel.rowconfigure(6, weight=1)
        return panel

    def entry(self, panel, row, label, value, span=1):
        ttk.Label(panel, text=label).grid(row=row, column=0, sticky="w", padx=(0, 10))
        entry = ttk.Entry(panel, textvariable=value)
        entry.grid(row=row, column=1, columnspan=span, sticky="ew", pady=4)
        return entry

    def file_field(self, panel, row, label, value, save=False):
        entry = self.entry(panel, row, label, value)
        dialog = filedialog.asksaveasfilename if save else filedialog.askopenfilename

        def browse():
            path = dialog(parent=self.root)
            if path:
                value.set(path)

        button = ttk.Button(panel, text="Browse…", command=browse)
        button.grid(row=row, column=2, sticky="ew", padx=(8, 0), pady=4)
        return entry, button

    def buttons(self, panel, row, *actions):
        group = ttk.Frame(panel)
        group.grid(row=row, column=0, columnspan=3, sticky="w", pady=5)
        buttons = []
        for title, action in actions:
            button = ttk.Button(group, text=title, command=action)
            button.pack(side="left", padx=(0, 6))
            buttons.append(button)
        return buttons

    def log_widget(self, panel):
        log = ScrolledText(panel, width=43, height=9, wrap="word", state="disabled")
        log.grid(row=6, column=0, columnspan=3, sticky="nsew", pady=(8, 0))
        return log

    def log(self, widget, line, clear=False):
        widget.configure(state="normal")
        if clear:
            widget.delete("1.0", "end")
        widget.insert("end", line + "\n")
        widget.configure(state="disabled")
        widget.see("end")

    def error(self, message):
        messagebox.showerror("FileTransfer test", message, parent=self.root)

    def launch(self, role, log, status, *args):
        for profile in ("release", "debug"):
            binary = ENGINE / "target" / profile / "filetransfer"
            if binary.is_file():
                break
        else:
            self.error("Build the CLI with cargo build --locked --release from Project/engine.")
            return None

        try:
            flags = ("--direct",) if self.connection.get() == "Local Wi-Fi" else ()
            child = CliProcess(binary, role, *flags, *args)
        except OSError as error:
            self.error(f"Could not start the Rust CLI.\n{error}")
            return None
        self.processes[role] = child
        self.log(log, status, clear=True)
        self.update_controls()
        return child

    def start_sender(self):
        source = os.path.expanduser(self.source.get())
        if not os.path.isfile(source):
            self.error("Choose a file to send.")
            return
        limit = self.limit.get().strip()
        if limit not in ("1", "2", "3", "4", "5"):
            self.error("Choose between 1 and 5 recipients.")
            return
        self.launch("send", self.sender_log, "Opening share…", source, limit)

    def start_receiver(self):
        invite = self.join_invite.get().strip()
        name = self.name.get().strip()
        destination = os.path.expanduser(self.destination.get())
        if (
            not invite.startswith("ft1.")
            or len(invite) > 512
            or any(char.isspace() for char in invite)
        ):
            self.error("Paste the full invite token starting with ft1.")
            return
        if not name or len(name.encode("utf-8")) > 64 or "\n" in name or "\r" in name:
            self.error("Enter a display name of up to 64 UTF-8 bytes on one line.")
            return
        if not destination:
            self.error("Choose where to save the file.")
            return
        if os.path.lexists(destination):
            self.error("Choose a new path for the saved file.")
            return

        child = self.launch("receive", self.receiver_log, "Requesting approval…", destination)
        if child is not None and not child.write(invite, name):
            self.log(self.receiver_log, "Could not send the invite to the engine.")

    def copy_share_invite(self):
        self.root.clipboard_clear()
        self.root.clipboard_append(self.share_invite.get())

    def paste_join_invite(self):
        try:
            self.join_invite.set(self.root.clipboard_get().strip())
        except tk.TclError:
            self.error("Copy an invite from the sender first.")

    def answer_join(self, action):
        code = self.request.get().partition(" ")[0]
        if self.processes["send"].write(f"{action} {code}"):
            del self.requests[code]
            self.update_requests()
        self.update_controls()

    def answer_offer(self, answer):
        self.awaiting_save = False
        if self.processes["receive"].write(answer):
            message = "Downloading…" if answer == "y" else "Declining the download…"
            self.log(self.receiver_log, message)
        self.update_controls()

    def update_requests(self):
        values = tuple(f"{code}  {name}" for code, name in self.requests.items())
        self.request.configure(values=values)
        if self.request.get() not in values:
            self.request.set(values[0] if values else "")

    def sender_output(self, line):
        if line.startswith("Invite "):
            self.share_invite.set(line.removeprefix("Invite "))
            self.log(self.sender_log, "Invite ready.")
        elif line.startswith("Join request "):
            name, _, code = line.removeprefix("Join request ").rpartition(" ")
            self.requests[code] = name
            self.update_requests()
            self.log(self.sender_log, line)
        elif not line.startswith("Enter approve CODE"):
            self.log(self.sender_log, line)

    def receiver_output(self, line):
        if line in ("Paste the invite token.", "Enter your display name."):
            return
        if line.startswith("Matching code "):
            self.matching_code.set(line.removeprefix("Matching code "))
            self.log(self.receiver_log, "Waiting for sender approval.")
            return
        if line.startswith("Accept the download?"):
            self.awaiting_save = True
            return
        self.log(self.receiver_log, line)

    def finished(self, role, child, status, log):
        del self.processes[role]
        try:
            child.process.stdin.close()
        except OSError:
            pass
        if role == "send":
            self.share_invite.set("")
            self.requests.clear()
            self.update_requests()
        else:
            self.matching_code.set("—")
            self.awaiting_save = False
        if status != 0 and not child.stopping:
            self.log(log, f"Engine exited with status {status}.")

    def poll_output(self):
        for role, on_line, log in (
            ("send", self.sender_output, self.sender_log),
            ("receive", self.receiver_output, self.receiver_log),
        ):
            child = self.processes.get(role)
            if child is None:
                continue
            while True:
                try:
                    event = child.events.get_nowait()
                except Empty:
                    break
                if isinstance(event, int):
                    self.finished(role, child, event, log)
                    break
                on_line(event)
        if self.closing and not self.processes:
            self.root.destroy()
            return
        self.update_controls()
        self.root.after(50, self.poll_output)

    def update_controls(self):
        sender = self.processes.get("send")
        receiver = self.processes.get("receive")
        can_send = sender is not None and not sender.stopping and not self.closing
        can_receive = receiver is not None and not receiver.stopping and not self.closing
        can_approve = can_send and self.request.get().partition(" ")[0] in self.requests
        can_save = can_receive and self.awaiting_save

        self.connection_input.configure(
            state="disabled" if self.processes or self.closing else "readonly"
        )
        self.request.configure(state="readonly" if can_send and self.requests else "disabled")
        for widget, enabled in (
            (self.start_share, sender is None),
            (self.join_share, receiver is None),
            (self.cancel_share, can_send),
            (self.cancel_download, can_receive),
            (self.copy_invite, can_send and bool(self.share_invite.get())),
            (self.approve, can_approve),
            (self.decline, can_approve),
            (self.save_file, can_save),
            (self.decline_file, can_save),
        ):
            widget.state(["!disabled"] if enabled and not self.closing else ["disabled"])
        for fields, child in ((self.send_inputs, sender), (self.receive_inputs, receiver)):
            state = ["disabled"] if child is not None or self.closing else ["!disabled"]
            for field in fields:
                field.state(state)

    def stop(self, role):
        self.processes[role].stop()
        log = self.sender_log if role == "send" else self.receiver_log
        self.log(log, "Cancelling…")
        self.update_controls()

    def close(self):
        if not self.closing:
            self.closing = True
            self.root.title("FileTransfer test – closing")
            for role in self.processes:
                self.stop(role)
            self.update_controls()


def main():
    root = tk.Tk()
    app = TransferGui(root)
    signal.signal(signal.SIGINT, lambda *_: root.after(0, app.close))
    root.mainloop()


if __name__ == "__main__":
    main()
