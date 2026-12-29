# Run from the repo root with VHS 2.0.1, ttyd, ffmpeg, Go, and JetBrains Mono.
# Go tests capture example output. Build the same example as an executable so
# the terminal shows its actual stdout. Only the package and entry point change.

Require go

Output "assets/demo.gif"
Output "assets/demo.mp4"

Set Shell "bash"
Set Columns 140
Set Rows 38
Set FontFamily "JetBrains Mono"
Set FontSize 15
Set Theme "GitHub Dark"
Set Padding 14
Set Framerate 20
Set TypingSpeed 35ms
Set WaitTimeout 60s

Hide
Type `unset PROMPT_COMMAND; PS1='slackkit $ '`
Enter
Type@1ms `demo_dir=$(mktemp -d) && trap 'rm -rf -- "$demo_dir"' EXIT && sed -e '1s/^package slackkit_test$/package main/' -e 's/^func Example() {/func main() {/' example_test.go > "$demo_dir/main.go" && go build -o "$demo_dir/slackkit-example" "$demo_dir/main.go" && export PATH="$demo_dir:$PATH" && printf '\nExample built\n'`
Enter
Wait+Screen /(?m)^Example built/
Sleep 250ms
Ctrl+L
Show

Sleep 500ms
Type "sed -n '13,31p' example_test.go"
Enter
Sleep 5s
Type "slackkit-example"
Enter
Wait+Screen@5s /server down: maybe sent: false/
Sleep 7s

Hide
Ctrl+D
