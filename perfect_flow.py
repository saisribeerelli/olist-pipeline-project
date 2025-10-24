from prefect import flow, task
import subprocess

@task(retries=1)
def run_etl():
    subprocess.run(["python", "etl_pipeline.py"], check=True)

@flow(name="olist_etl_flow")
def main_flow():
    run_etl()

if __name__ == "__main__":
    main_flow()
