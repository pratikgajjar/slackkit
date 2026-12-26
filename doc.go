// Package slackkit is the root of four packages for Slack apps that send each
// post at most once and catch up on messages their socket missed: api (Web
// API calls, at-most-once writes), stream (Socket Mode kept live, with
// catch-up), mrkdwn (Block Kit layout) and slacktest (a fake Slack with fault
// injection). See the README and docs/limits.md.
package slackkit
