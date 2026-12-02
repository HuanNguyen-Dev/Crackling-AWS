# Crackling Cloud (using Amazon Web Services)

[Crackling](https://github.com/bmds-lab/Crackling) is one of the leading CRISPR-Cas9 guide RNA design tools. 

In this implementation of Crackling, we use generally-available computing technologies by Amazon Web Services (AWS) so anyone can design high-quality gRNA without needing a supercomputer/HPC, nor having to send their data to a third-party.

With thanks to our colleagues at the CSIRO for their support during the development of this edition of the pipeline.

For support, contact Jake Bradford.

## As seen at...

**The International Conference for High Performance Computing, Networking, Storage, and Analysis (Supercomputing) 2024**

... in the Workshop: "WHPC: Diversity and Inclusion for All" ([abstract](https://sc24.supercomputing.org/proceedings/workshops/workshop_pages/ws_whpc124.html))

*Event-driven high-performance cloud computing for CRISPR-Cas9 guide RNA design*

Divya Joy<sup>1</sup>, Jacob Bradford<sup>1</sup>

<sup>1</sup> Queensland University of Technology, Brisbane, Australia 

**The Annual Conference of the Australian Bioinformatics and Computational Biology Society 2020**

*CRISPR, faster, better - The Crackling method for whole-genome target detection*

Jacob Bradford<sup>1</sup>, Timothy Chappell<sup>1</sup>, Brendan Hosking<sup>2</sup>, Laurence Wilson<sup>2</sup>, Dimitri Perrin<sup>1</sup>


<sup>1</sup> Queensland University of Technology, Brisbane, Australia 

<sup>2</sup> Commonwealth Scientific and Industrial Research Organisation (CSIRO), Sydney, Australia 

## Please cite us

Please cite our paper when using Crackling:

> Bradford, J., Joy, D., Winsen, M., Meurant, N., Wilkins, M., Wilson, L., Bauer, D., & Perrin, D. (2024). Crackling Cloud: an event-driven, cloud-based CRISPR-Cas9 guide RNA design tool. bioRxiv, 2024-12.

> Bradford, J., Chappell, T., & Perrin, D. (2022). *Rapid whole-genome identification of high quality CRISPR guide RNAs with the Crackling method.* The CRISPR Journal, 5(3), 410-421.

The standalone implementation is available on GitHub, [here](https://github.com/bmds-lab/Crackling).

# Deploy from GitHub Actions

This guide explains how to deploy the **Crackling-AWS** application using GitHub Actions. The workflow will make the software available in your AWS account.

## Step 1: Create an AWS Account

If you don't already have an AWS account, sign up at [https://aws.amazon.com/](https://aws.amazon.com/) and complete the account setup process.

## Step 2: Fork the Repository

1. Go to the Crackling-AWS GitHub repository.
2. Click the **Fork** button at the top-right corner.

## Step 3: Set Up GitHub Secrets and Variables

The workflow requires your AWS credentials and configuration:

1. Go to your forked repository on GitHub.
2. Navigate to **Settings → Secrets and variables → Actions → Secrets**.
3. Add the following repository secrets:

   * `AWS_ACCESS_KEY_ID` – Your AWS access key ID
   * `AWS_SECRET_ACCESS_KEY` – Your AWS secret access key
   * `AWS_SESSION_TOKEN` – (Optional) Only if using temporary credentials

4. Add the following repository variables:

   * `AWS_REGION` – The AWS region to deploy resources (e.g., `ap-southeast-2`)
   * `AWS_STACK_NAME` – The name you want for your CloudFormation stack (e.g., `CracklingStack`)

## Step 4: Start the Deployment

Once the secrets and variables are set:

1. Go to the **Actions** tab in your forked repository.
2. Select the workflow **Deploy Crackling-AWS**.
3. Click **Run workflow**.
4. Wait for the workflow to complete. You can see the progress in real time. It might take about 15 minutes.

## Step 5: Verify Deployment

GitHub should report that the workflow succeeded. The final step of the workflow should be labeled as "Complete job".

Optionally, check your AWS account to confirm resources are created (Lambda, S3, DynamoDB, SQS, etc.).

## Step 6: Access Crackling Cloud

After the deployment finishes, two links will be provided to you. They are found in a section of the workflow log, labeled as "Crackling Interface URLs". 

1. The "CloudfrontURL" is the web application that you use to start the guide design process.
2. The "CracklingRestApiEndpoint" is the REST API for programmatically accessing your deployment of the Crackling software (for advanced users).

Access your deployment of Crackling Cloud using the generated URLs:

    - The CloudFront URL provides you access to a simple web interface to submit jobs and retrieve results.

    - The API endpoint URL provides you access to same features of the web interface but allows you to write custom scripts or use third-party tools to interface with your deployment of Crackling Cloud.

   For example,

   ```
    CloudfrontURL: d123q1z2zzz999.cloudfront.net
	
    CracklingRestApiEndpoint: https://e123456789.execute-api.ap-southeast-2.amazonaws.com/prod/
   ```

## Step 7: Run a test job

Before submitting an example, [stage a prebuilt ISSL index](#test-off-target-scoring-on-aws)
for its genome accession.

Submit a job with these details (provided as defaults):

   **Query sequence:**

   ```
   ATCGATCGATCGATCGATCGAGGATCGATCGATCGATCGATCGTGGCCAATCGATCGATCGATCGATCG
   ```

   **Genome Accession:**

   ```
   GCA_000482205.1
   ```

Try a larger job, designing guides for the TFL1 gene of Arabidopsis Thaliana.

   **Query sequence:**

   ```
   AAATAGATGTCTCGGTCGTCTCTTTGTCTCCCAAATCACTACAAATCTCTCTTTTCCTCTAAGTTAACAAAAGAAAATGGAGAATATGGGAACTAGAGTGATAGAGCCATTGATAATGGGGAGAGTGGTAGGAGATGTTCTTGATTTCTTCACTCCAACAACTAAGATGAATGTTAGTTATAACAAGAAGCAAGTCTCCAATGGCCATGAGCTCTTTCCTTCTTCTGTTTCCTCCAAGCCTAGGGTTGAGATCCATGGTGGTGATCTCAGATCCTTCTTCACTTTGGTGATGATAGACCCAGATGTTCCAGGTCCTAGTGACCCCTTTCTAAAAGAACACCTGCACTGGATCGTTACAAACATTCCCGGCACAACAGATGCTACGTTTGGCAAAGAGGTGGTGAGCTATGAATTGCCAAGGCCAAGCATAGGGATACATAGGTTTGTGTTTGTTCTGTTCAGGCAGAAGCAAAGACGTGTTATCTTTCCTAATATCCCTTCGAGAGATCACTTCAACACTCGTAAATTTGCGGTCGAGTATGATCTTGGTCTCCCTGTCGCGGCCGTCTTCTTTAACGCACAAAGAGAAACCGCTGCACGCAAACGCTAGTTTCATGATTGTCATAAACTGCAAAAATGAAAGAAGAAAATTTGCATGTAATCTCATGTTTATTTGTGTTCTGAATTTCCGTACTCTGAATAAAAACTGCCAAAGATGAGTTGAATCCGAAATATCAATTGAGTTTACAGAAGTATTGATAACGATCTGTCGATTATCAGAATAAAAACTAGATTAATTGCATATCATGTTTAGCATTGTAATACTACAAAAATAGTAAACTCTTGATTAATTAATAAAATCTAAGTTGC
   ```

   **Genome Accession:**

   ```
   GCF_000001735.4
   ```


## Step 8: Inspect results

After submitting the job, the interface will automatically switch to the 'retrieve results' tab. Click on the green 'Retrieve Results' button, progressively, until all results are ready. The status indicator will how analysis is progressing:


    ```
    Identified 3 candidate guides
    Completed efficiency evaluation for 0 guides
    Completed specificity evaluation for 0 guides
    ```

    The sample inputs will generate three guide RNA. 

    - Start, end and strand describe where the guide RNA are found along the input gene sequence.

    - The guide RNA itself is the sequence

    - Consensus results reflects the predictive efficiency of the guide RNA. See the 'About' tab for more information. You should use guides that have scored at least two out of three.

    - Off-target score reflects the predicted specificity of the guide RNA. See the 'About' tab for more information. You should use guides that have scored at least 75 out of 100. 
    
## Step 9: (optional) Destroy stack

To remove Crackling-AWS from your cloud account, run the "Destroy Crackling-AWS" GitHub workflow.

Note: this will delete all data, including results generated by Crackling. This is highly destructive and cannot be undone.

As per step 3, this workflow requires your AWS credentials and configuration:

1. Go to your forked repository on GitHub.
2. Navigate to **Settings → Secrets and variables → Actions → Secrets**.
3. Add the following repository secrets:

   * `AWS_ACCESS_KEY_ID` – Your AWS access key ID
   * `AWS_SECRET_ACCESS_KEY` – Your AWS secret access key
   * `AWS_SESSION_TOKEN` – (Optional) Only if using temporary credentials

4. Add the following repository variables:

   * `AWS_REGION` – The AWS region to deploy resources (e.g., `ap-southeast-2`)
   * `AWS_STACK_NAME` – The name you want for your CloudFormation stack (e.g., `CracklingStack`)

Run the "Destroy Crackling-AWS" workflow. You will need to acknowledge the permanent destruction of the deployment by typing 'yes' in the acknowledgement field. 

If this workflow fails, you may need to destroy the Stack from the AWS CloudFormation console.

# Deploy from your local machine

This process is useful for developers. If you are wanting to design guides but not contribute to the development of Crackling-AWS, then this is not the option for you.

Note to developers: the GitHub workflow best describes the deployment process.

## Step 1: Create an AWS account

If you do not have an AWS account, follow [this](https://aws.amazon.com/resources/create-account/) AWS user guide

## Step 2: Clone the repository

Use git to clone this repository, or download a Zip copy from GitHub.

## Step 3: Deploy the software

Follow the deployment instructions below.

## Step 4: Access Crackling Cloud

Access your deployment of Crackling Cloud using the generated URLs:

    - The CloudFront URL provides you access to a simple web interface to submit jobs and retrieve results.

    - The API endpoint URL provides you access to same features of the web interface but allows you to write custom scripts or use third-party tools to interface with your deployment of Crackling Cloud.

   For example,

   ```
    CloudfrontURL: d123q1z2zzz999.cloudfront.net
	
    CracklingRestApiEndpoint: https://e123456789.execute-api.ap-southeast-2.amazonaws.com/prod/
   ```

## Step 5: Run a test job

Before submitting an example, [stage a prebuilt ISSL index](#test-off-target-scoring-on-aws)
for its genome accession.

Submit a job with these details (provided as defaults):

    **Query sequence:**

   ```
   ATCGATCGATCGATCGATCGAGGATCGATCGATCGATCGATCGTGGCCAATCGATCGATCGATCGATCG
   ```

   **Genome Accession:**

   ```
   GCA_000482205.1
   ```

## Step 6: Inspect results

After submitting the job, the interface will automatically switch to the 'retrieve results' tab. Click on the green 'Retrieve Results' button, progressively, until all results are ready. The status indicator will how analysis is progressing:


    ```
    Identified 3 candidate guides
    Completed efficiency evaluation for 0 guides
    Completed specificity evaluation for 0 guides
    ```

    The sample inputs will generate three guide RNA. 

    - Start, end and strand describe where the guide RNA are found along the input gene sequence.

    - The guide RNA itself is the sequence

    - Consensus results reflects the predictive efficiency of the guide RNA. See the 'About' tab for more information. You should use guides that have scored at least two out of three.

    - Off-target score reflects the predicted specificity of the guide RNA. See the 'About' tab for more information. You should use guides that have scored at least 75 out of 100. 

# Architecture

The off-target scoring path uses a prebuilt ISSL index in the genome S3 bucket at
`<accession>/issl/<accession>.issl`. The Coordinator reads the index metadata,
Target Scan publishes guides, and the Dispatcher plans the byte ranges for
their selected buckets. The Mapper Lambda downloads those ranges and runs the
AVX2 scorer. The Reducer writes the MIT and CFD scores to DynamoDB. See the
[modules overview](modules/README.md#off-target-scoring).

# Development instructions

Be sure you have cloned this repository to your computer.

## Step 1: Install the AWS command-line interface

Follow the AWS Documentation for [Getting started with the AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-getting-started.html)

## Step 2: Install the AWS Cloud Development Kit

Follow the AWS Documentation for [Getting started with the AWS CDK](https://docs.aws.amazon.com/cdk/v2/guide/getting_started.html)

## Step 3: Shared objects (for binaries)

CDK packages the shared libraries under `layers/lib/lib/`. The
[Mapper build instructions](layers/isslMapper/README.md#build-the-mapper)
show how to verify the Linux binary against those libraries in the Lambda image.

## Step 4: Installing dependencies

Use the layer requirements and installation steps in the
[deployment workflow](.github/workflows/aws-stack-deploy.yml).

## Step 5: Further Reading

Please now proceed to read the following documentation for futher install instructions (/understanding) for the application:
 - `layers/README.md`
 - `modules/README.md`
 - `aws/README.md`

## Step 6: Deploying using the CDK

Working from the `aws` directory:

```bash
# Run this during first deployment
cdk bootstrap aws://377188290550/ap-southeast-2
# Useful CDK commands include:
cdk synth # for creating the CloudFormation template without deploying
cdk deploy # for deploying the stack via CloudFormation
cdk deploy -c maxGuidesPerMapper=250 # optional: lower the default ceiling of 1,000
cdk destroy # for destroying the stack in CloudFormation
# add the `--profile` flag to indicate which set of AWS credentials you wish to use, e.g.  `--profile bmds`.
```

## Test off-target scoring on AWS

Upload a small prebuilt index in the new format to the genome S3 bucket at
`<accession>/issl/<accession>.issl`. The job scheduler also requires
`<accession>/issl/<accession>.offtargets` and staged FASTA under
`<accession>/fasta/`. Submit a job for that accession with known expected
scores. Confirm the Mapper writes its S3 result and the Reducer
persists the MIT and CFD scores and advances progress to the expected guide
count. Keep the masks, guide sequences, and scoring settings fixed when
comparing runs. For larger tests, record billed Lambda duration and the
Mapper's download time, bytes, and S3 request count.

The bundled index-creation Lambda still writes the older format. Use a prebuilt
index for this test. See [deployment and cutover notes](aws/README.md#off-target-scoring).
