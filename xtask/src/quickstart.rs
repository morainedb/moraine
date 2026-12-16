//! The `quickstart` task: the launch-stack button the getting-started
//! guide publishes. `--check` fails when the button has drifted from
//! where the template is published; `--publish` uploads the template
//! there.

use std::{fs, process::Command};

use anyhow::{Context, bail, ensure};

use crate::duckdb::{run, workspace_root};

/// The template the button launches.
const TEMPLATE: &str = "deploy/aws/catalog-bucket.yml";

/// The page carrying the button.
const GUIDE: &str = "site/src/content/docs/guide/getting-started.md";

/// The public bucket serving the template. `CloudFormation` reads a
/// template only out of S3, so the published copy cannot sit with the
/// rest of the site on GitHub Pages.
const BUCKET: &str = "moraine-quickstart";

/// The region holding `BUCKET`, which the template's URL names.
const BUCKET_REGION: &str = "us-east-1";

/// Where the template is published in `BUCKET`.
const KEY: &str = "latest/catalog-bucket.yml";

/// The region the button opens the console in, which the guide's own
/// secret examples name. The template is served from `BUCKET_REGION`
/// wherever the stack itself is created.
const LAUNCH_REGION: &str = "us-west-2";

/// The stack name the button fills in.
const STACK_NAME: &str = "moraine-lake";

/// Checks or publishes the button's template.
pub fn run_task(arguments: &[String]) -> anyhow::Result<()> {
    let root = workspace_root();
    match arguments {
        [flag] if flag == "--check" => {
            let guide =
                fs::read_to_string(root.join(GUIDE)).with_context(|| format!("reading {GUIDE}"))?;
            check(&guide)
        }
        [flag] if flag == "--publish" => publish(),
        _ => bail!("usage: cargo xtask quickstart --check|--publish"),
    }
}

/// The published template's URL, in the path style the `CloudFormation`
/// console accepts.
fn template_url() -> String {
    format!("https://s3.{BUCKET_REGION}.amazonaws.com/{BUCKET}/{KEY}")
}

/// The console link that opens the stack's review page with the template
/// and stack name already filled in.
fn launch_url() -> String {
    format!(
        "https://console.aws.amazon.com/cloudformation/home?region={LAUNCH_REGION}\
         #/stacks/create/review?templateURL={}&stackName={STACK_NAME}",
        percent_encode(&template_url())
    )
}

/// Percent-encodes everything outside the unreserved set, so the
/// template's own `:` and `/` survive as a query parameter.
fn percent_encode(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(byte).to_string()
            }
            other => format!("%{other:02X}"),
        })
        .collect()
}

/// Fails when the guide no longer carries the button this task publishes.
fn check(guide: &str) -> anyhow::Result<()> {
    let expected = launch_url();
    ensure!(
        guide.contains(&expected),
        "{GUIDE} does not carry the launch-stack link for {}; the button must point at \
         `{expected}`",
        template_url()
    );
    println!(
        "{GUIDE}: the launch-stack button points at {}",
        template_url()
    );
    Ok(())
}

/// Validates the template and uploads it to the bucket the button reads.
/// The bucket and its public read policy are created once by hand; this
/// replaces the object they serve.
fn publish() -> anyhow::Result<()> {
    let template = workspace_root().join(TEMPLATE);
    ensure!(
        template.is_file(),
        "{TEMPLATE} is missing; it is the template the button launches"
    );

    run(Command::new("aws").args([
        "cloudformation",
        "validate-template",
        "--template-body",
        &format!("file://{}", template.display()),
    ]))?;

    run(Command::new("aws").args([
        "s3",
        "cp",
        &template.display().to_string(),
        &format!("s3://{BUCKET}/{KEY}"),
        "--region",
        BUCKET_REGION,
        "--content-type",
        "text/yaml",
    ]))?;

    println!("published {TEMPLATE} to {}", template_url());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_template_url_is_percent_encoded_into_the_link() {
        let link = launch_url();
        assert!(
            link.contains("templateURL=https%3A%2F%2Fs3."),
            "the template's scheme and slashes are encoded: {link}"
        );
        assert!(
            !link.contains("templateURL=https://"),
            "the raw URL would end the query parameter early: {link}"
        );
    }

    #[test]
    fn a_guide_without_the_button_is_an_error() {
        let error = check("no button here\n").expect_err("the button is missing");
        assert!(
            error.to_string().contains(GUIDE),
            "names the page that lost it"
        );
    }

    /// The published guide carries the button this task publishes.
    #[test]
    fn the_guide_carries_the_current_button() {
        let guide = fs::read_to_string(workspace_root().join(GUIDE)).expect("reading the guide");
        check(&guide).expect("the guide carries the current launch-stack button");
    }
}
