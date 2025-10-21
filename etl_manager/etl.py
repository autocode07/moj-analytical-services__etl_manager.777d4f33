from etl_manager.utils import read_json, write_json, _dict_merge, _validate_string, _glue_client, _unnest_github_zipfile_and_return_new_zip_path, _s3_client, _s3_resource
from urllib.request import urlretrieve
import os
import re
import json
import tempfile
import zipfile
import shutil
import glob
import time

# Create temp folder - upload to s3
# Lock it in
# Run job - check if job exists and lock in temp folder matches

class GlueJob:
    """
    Take a folder structure on local disk.

    Folder must be formatted as follows:
    job_folder
      job.py
      glue_py_resources/
        zip and python files
        github_zip_urls.txt <- file containing urls of additional zip files e.g. on github
      glue_resources/
        txt, sql, json, or csv files

    Can then run jobs on aws glue using this class.

    If include_shared_job_resources is True then glue_py_resources and glue_resources folders inside a special named folder 'shared_glue_resources'
    will also be referenced.
    glue_jobs (parent folder to 'job_folder')
      shared_glue_resources
        glue_py_resources/
          zip, python and zip_urls
        glue_resources/
          txt, sql, json, or csv files
      job_folder
        etc...
    """

    def __init__(self, job_folder, bucket, job_role, job_name=None,
        job_arguments={}, include_shared_job_resources=True):
        """TODO: Implement this function"""
        self._job_folder = os.path.abspath(job_folder)
        self._bucket = bucket
        self.job_role = job_role
        self._job_name = job_name if job_name else os.path.basename(self._job_folder)
        self._job_arguments = job_arguments.copy()
        self.include_shared_job_resources = include_shared_job_resources
        self._job_run_id = None

    @property
    def job_folder(self):
        """TODO: Implement this function"""
        return self._job_folder

    @property
    def job_path(self):
        """TODO: Implement this function"""
        return os.path.join(self._job_folder, 'job.py')

    @property
    def s3_job_folder_inc_bucket(self):
        """TODO: Implement this function"""
        return f"s3://{self._bucket}/glue_jobs/{self._job_name}"

    @property
    def s3_job_folder_no_bucket(self):
        """TODO: Implement this function"""
        return f"glue_jobs/{self._job_name}"

    @property
    def s3_metadata_base_folder_inc_bucket(self):
        """TODO: Implement this function"""
        return f"s3://{self._bucket}/etl_manager_metadata"

    @property
    def s3_metadata_base_folder_no_bucket(self):
        """TODO: Implement this function"""
        return "etl_manager_metadata"

    @property
    def job_parent_folder(self):
        """TODO: Implement this function"""
        return os.path.dirname(self._job_folder)

    @property
    def etl_root_folder(self):
        """TODO: Implement this function"""
        return os.path.dirname(self.job_parent_folder)

    @property
    def job_arguments(self):
        """TODO: Implement this function"""
        return self._job_arguments

    @job_arguments.setter
    def job_arguments(self, job_arguments):
        """TODO: Implement this function"""
        self._job_arguments = job_arguments.copy()

    @property
    def bucket(self):
        """TODO: Implement this function"""
        return self._bucket

    @bucket.setter
    def bucket(self, bucket):
        """TODO: Implement this function"""
        self._bucket = bucket

    @property
    def job_name(self):
        """TODO: Implement this function"""
        return self._job_name

    @job_name.setter
    def job_name(self, job_name):
        """TODO: Implement this function"""
        self._job_name = job_name

    @property
    def job_run_id(self):
        """TODO: Implement this function"""
        return self._job_run_id

    def _check_nondup_resources(self, resources_list):
        """TODO: Implement this function"""
        basenames = [os.path.basename(r) for r in resources_list]
        if len(basenames) != len(set(basenames)):
            duplicates = [x for x in basenames if basenames.count(x) > 1]
            raise ValueError(f"Duplicate resource files found: {duplicates}")

    def _get_github_resource_list(self):
        """TODO: Implement this function"""
        github_urls = []
        
        # Check job folder
        job_github_file = os.path.join(self._job_folder, 'glue_py_resources', 'github_zip_urls.txt')
        if os.path.exists(job_github_file):
            with open(job_github_file, 'r') as f:
                github_urls.extend([line.strip() for line in f if line.strip()])
        
        # Check shared resources if enabled
        if self.include_shared_job_resources:
            shared_github_file = os.path.join(self.job_parent_folder, 'shared_glue_resources', 'glue_py_resources', 'github_zip_urls.txt')
            if os.path.exists(shared_github_file):
                with open(shared_github_file, 'r') as f:
                    github_urls.extend([line.strip() for line in f if line.strip()])
        
        return github_urls

    def _list_folder_with_regex(self, folder_path, regex):
        """TODO: Implement this function"""
        if not os.path.exists(folder_path):
            return []
        
        pattern = re.compile(regex)
        files = []
        for file in os.listdir(folder_path):
            if pattern.match(file):
                files.append(os.path.join(folder_path, file))
        return files

    def _get_py_resources(self):
        """TODO: Implement this function"""
        py_resources = []
        
        # Job folder py resources
        job_py_folder = os.path.join(self._job_folder, 'glue_py_resources')
        py_resources.extend(self._list_folder_with_regex(job_py_folder, r'.*\.(py|zip)$'))
        
        # Shared py resources if enabled
        if self.include_shared_job_resources:
            shared_py_folder = os.path.join(self.job_parent_folder, 'shared_glue_resources', 'glue_py_resources')
            py_resources.extend(self._list_folder_with_regex(shared_py_folder, r'.*\.(py|zip)$'))
        
        # Download and process GitHub resources
        for url in self._get_github_resource_list():
            zip_path = self._download_github_zipfile_and_rezip_to_glue_file_structure(url)
            if zip_path:
                py_resources.append(zip_path)
        
        self._check_nondup_resources(py_resources)
        return py_resources

    def _get_resources(self):
        """TODO: Implement this function"""
        resources = []
        
        # Job folder resources
        job_resources_folder = os.path.join(self._job_folder, 'glue_resources')
        resources.extend(self._list_folder_with_regex(job_resources_folder, r'.*\.(txt|sql|json|csv)$'))
        
        # Shared resources if enabled
        if self.include_shared_job_resources:
            shared_resources_folder = os.path.join(self.job_parent_folder, 'shared_glue_resources', 'glue_resources')
            resources.extend(self._list_folder_with_regex(shared_resources_folder, r'.*\.(txt|sql|json|csv)$'))
        
        self._check_nondup_resources(resources)
        return resources

    def _get_metadata_paths(self):
        """
        Enumerate the relative path for all metadata json files
        """
        """TODO: Implement this function"""
        metadata_paths = []
        
        # Look for json files in job folder
        for root, dirs, files in os.walk(self._job_folder):
            for file in files:
                if file.endswith('.json'):
                    full_path = os.path.join(root, file)
                    rel_path = os.path.relpath(full_path, self._job_folder)
                    metadata_paths.append(rel_path)
        
        return metadata_paths

    def _download_github_zipfile_and_rezip_to_glue_file_structure(self, url):
        """TODO: Implement this function"""
        try:
            # Create temporary directory
            temp_dir = tempfile.mkdtemp()
            
            # Download the zip file
            zip_filename = os.path.basename(url.split('/')[-1])
            if not zip_filename.endswith('.zip'):
                zip_filename += '.zip'
            
            zip_path = os.path.join(temp_dir, zip_filename)
            urlretrieve(url, zip_path)
            
            # Use utility function to unnest and return new zip path
            new_zip_path = _unnest_github_zipfile_and_return_new_zip_path(zip_path)
            
            return new_zip_path
        except Exception as e:
            print(f"Error downloading GitHub resource from {url}: {e}")
            return None

    def sync_job_to_s3_folder(self):
        """TODO: Implement this function"""
        s3_client = _s3_client()
        
        # Upload main job file
        s3_client.upload_file(
            self.job_path,
            self._bucket,
            f"{self.s3_job_folder_no_bucket}/job.py"
        )
        
        # Upload py resources
        for py_resource in self._get_py_resources():
            filename = os.path.basename(py_resource)
            s3_client.upload_file(
                py_resource,
                self._bucket,
                f"{self.s3_job_folder_no_bucket}/glue_py_resources/{filename}"
            )
        
        # Upload other resources
        for resource in self._get_resources():
            filename = os.path.basename(resource)
            s3_client.upload_file(
                resource,
                self._bucket,
                f"{self.s3_job_folder_no_bucket}/glue_resources/{filename}"
            )

    def _create_glue_job_definition(self):
        """TODO: Implement this function"""
        glue_client = _glue_client()
        
        # Get S3 paths for resources
        py_resources = self._get_py_resources()
        s3_py_resources = []
        for py_resource in py_resources:
            filename = os.path.basename(py_resource)
            s3_py_resources.append(f"{self.s3_job_folder_inc_bucket}/glue_py_resources/{filename}")
        
        job_definition = {
            'Name': self._job_name,
            'Role': self.job_role,
            'Command': {
                'Name': 'glueetl',
                'ScriptLocation': f"{self.s3_job_folder_inc_bucket}/job.py",
                'PythonVersion': '3'
            },
            'DefaultArguments': {
                '--job-language': 'python',
                '--additional-python-modules': '',
                '--extra-py-files': ','.join(s3_py_resources) if s3_py_resources else '',
                **{f'--{k}': str(v) for k, v in self._job_arguments.items()}
            },
            'MaxRetries': 0,
            'Timeout': 2880,
            'MaxCapacity': 2.0
        }
        
        try:
            glue_client.create_job(**job_definition)
        except glue_client.exceptions.AlreadyExistsException:
            glue_client.update_job(JobName=self._job_name, JobUpdate=job_definition)

    def run_job(self, sync_to_s3_before_run=True):
        """TODO: Implement this function"""
        if sync_to_s3_before_run:
            self.sync_job_to_s3_folder()
        
        self._create_glue_job_definition()
        
        glue_client = _glue_client()
        response = glue_client.start_job_run(
            JobName=self._job_name,
            Arguments={f'--{k}': str(v) for k, v in self._job_arguments.items()}
        )
        
        self._job_run_id = response['JobRunId']
        return self._job_run_id

    @property
    def job_status(self):
        """TODO: Implement this function"""
        if not self._job_run_id:
            return None
        
        glue_client = _glue_client()
        response = glue_client.get_job_run(JobName=self._job_name, RunId=self._job_run_id)
        return response['JobRun']

    @property
    def is_running(self):
        """TODO: Implement this function"""
        status = self.job_status
        if not status:
            return False
        return status['JobRunState'] in ['STARTING', 'RUNNING', 'STOPPING']

    @property
    def job_run_state(self):
        """TODO: Implement this function"""
        status = self.job_status
        if not status:
            return None
        return status['JobRunState']

    def delete_job(self):
        """TODO: Implement this function"""
        glue_client = _glue_client()
        try:
            glue_client.delete_job(JobName=self._job_name)
        except glue_client.exceptions.EntityNotFoundException:
            pass  # Job doesn't exist, nothing to delete

    def delete_s3_job_temp_folder(self):
        """TODO: Implement this function"""
        s3_resource = _s3_resource()
        bucket = s3_resource.Bucket(self._bucket)
        
        # Delete all objects in the job folder
        bucket.objects.filter(Prefix=f"{self.s3_job_folder_no_bucket}/").delete()
