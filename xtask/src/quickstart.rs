//! The `quickstart` task: the launch-stack buttons the README and the
//! getting-started guide publish. `--check` fails when a button has
//! drifted from where its template is published; `--publish` uploads the
//! templates there.

use std::{fs, process::Command};

use anyhow::{Context, bail, ensure};

use crate::duckdb::{run, workspace_root};

/// The public bucket serving the templates. `CloudFormation` reads a
/// template only out of S3, so the published copies cannot sit with the
/// rest of the site on GitHub Pages.
const BUCKET: &str = "moraine-quickstart";

/// The region holding `BUCKET`, which a template's URL names.
const BUCKET_REGION: &str = "us-east-1";

/// The region a button opens the console in, which the guide's own secret
/// examples name. The templates are served from `BUCKET_REGION` wherever
/// the stack itself is created.
const LAUNCH_REGION: &str = "us-west-2";

/// One template and the button that launches it.
struct Button {
    /// What the pages below call it.
    name: &'static str,
    /// The template in this repository.
    template: &'static str,
    /// Where the template is published in `BUCKET`.
    key: &'static str,
    /// The stack name the button fills in.
    stack_name: &'static str,
    /// Template parameters the button fills in.
    parameters: &'static [(&'static str, &'static str)],
}

/// Both lakes a button creates: one bucket, or that bucket with the
/// write-ahead log on a directory bucket beside it.
const BUTTONS: [Button; 2] = [
    Button {
        name: "standard",
        template: "deploy/aws/catalog-bucket.yml",
        key: "latest/catalog-bucket.yml",
        stack_name: "moraine-lake",
        parameters: &[],
    },
    Button {
        name: "express",
        template: "deploy/aws/catalog-bucket-express.yml",
        key: "latest/catalog-bucket-express.yml",
        stack_name: "moraine-lake-express",
        // A zone ID cannot be derived in a template, so the button fills
        // in the one the guide's own examples name.
        parameters: &[("AvailabilityZoneId", "usw2-az1")],
    },
];

/// A page publishing buttons, and which ones it carries.
struct Page {
    /// The page in this repository.
    path: &'static str,
    /// The buttons it must carry, by `Button::name`.
    buttons: &'static [&'static str],
}

/// The plain lake is offered wherever a bucket is; the Express variant
/// sits with the configuration that explains what it trades away.
const PAGES: [Page; 3] = [
    Page {
        path: "README.md",
        buttons: &["standard"],
    },
    Page {
        path: "site/src/content/docs/guide/getting-started.md",
        buttons: &["standard"],
    },
    Page {
        path: "site/src/content/docs/guide/configuration.md",
        buttons: &["express"],
    },
];

/// Checks or publishes the buttons' templates.
pub fn run_task(arguments: &[String]) -> anyhow::Result<()> {
    match arguments {
        [flag] if flag == "--check" => check(),
        [flag] if flag == "--publish" => publish(),
        _ => bail!("usage: cargo xtask quickstart --check|--publish"),
    }
}

/// The button of that name.
fn button(name: &str) -> anyhow::Result<&'static Button> {
    BUTTONS
        .iter()
        .find(|button| button.name == name)
        .with_context(|| format!("no `{name}` button"))
}

/// A published template's URL, in the path style the `CloudFormation`
/// console accepts.
fn template_url(button: &Button) -> String {
    format!(
        "https://s3.{BUCKET_REGION}.amazonaws.com/{BUCKET}/{}",
        button.key
    )
}

/// The console link that opens the stack's review page with the template,
/// stack name, and any parameters already filled in.
fn launch_url(button: &Button) -> String {
    let mut parameters = String::new();
    for (name, value) in button.parameters {
        parameters.push_str("&param_");
        parameters.push_str(name);
        parameters.push('=');
        parameters.push_str(&percent_encode(value));
    }

    format!(
        "https://console.aws.amazon.com/cloudformation/home?region={LAUNCH_REGION}\
         #/stacks/create/review?templateURL={}&stackName={}{parameters}",
        percent_encode(&template_url(button)),
        button.stack_name
    )
}

/// Percent-encodes everything outside the unreserved set, so a template's
/// own `:` and `/` survive as a query parameter.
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

/// Fails when a page no longer carries a button this task publishes.
fn check() -> anyhow::Result<()> {
    let root = workspace_root();
    for page in &PAGES {
        let contents = fs::read_to_string(root.join(page.path))
            .with_context(|| format!("reading {}", page.path))?;
        for name in page.buttons {
            carried(&contents, page.path, button(name)?)?;
        }
        println!("{}: carries {}", page.path, page.buttons.join(" and "));
    }
    Ok(())
}

/// Fails when `contents` does not link `button`'s published template.
fn carried(contents: &str, path: &str, button: &Button) -> anyhow::Result<()> {
    let expected = launch_url(button);
    ensure!(
        contents.contains(&expected),
        "{path} does not carry the `{}` launch-stack link; the button must point at `{expected}`",
        button.name
    );
    Ok(())
}

/// Validates every template and uploads it to the bucket the buttons
/// read. That bucket and its public read policy are created once by
/// hand; this replaces the objects they serve.
fn publish() -> anyhow::Result<()> {
    let root = workspace_root();
    for button in &BUTTONS {
        let template = root.join(button.template);
        ensure!(
            template.is_file(),
            "{} is missing; it is what the `{}` button launches",
            button.template,
            button.name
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
            &format!("s3://{BUCKET}/{}", button.key),
            "--region",
            BUCKET_REGION,
            "--content-type",
            "text/yaml",
        ]))?;

        println!("published {} to {}", button.template, template_url(button));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_template_url_is_percent_encoded_into_the_link() {
        let link = launch_url(button("standard").expect("the standard button"));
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
    fn a_parameter_is_filled_in_only_where_the_template_takes_one() {
        let express = launch_url(button("express").expect("the express button"));
        assert!(
            express.contains("&param_AvailabilityZoneId=usw2-az1"),
            "the zone a template cannot derive is filled in: {express}"
        );
        let standard = launch_url(button("standard").expect("the standard button"));
        assert!(
            !standard.contains("&param_"),
            "the plain lake asks nothing: {standard}"
        );
    }

    #[test]
    fn a_page_without_the_button_is_an_error() {
        let standard = button("standard").expect("the standard button");
        let error =
            carried("no button here\n", "page.md", standard).expect_err("the button is missing");
        assert!(
            error.to_string().contains("page.md"),
            "names the page that lost it"
        );
    }

    /// Every published page carries the buttons this task publishes.
    #[test]
    fn the_pages_carry_the_current_buttons() {
        check().expect("every page carries its current launch-stack buttons");
    }
}
