/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controller

import (
	"context"
	"os"
	"path/filepath"
	"regexp"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// expectAccepted sends a manifest to the API server without storing it. The
// API server refuses a value or a field that the CRD does not have.
func expectAccepted(name string, manifest []byte) {
	obj := &unstructured.Unstructured{}
	Expect(yaml.Unmarshal(manifest, &obj.Object)).To(Succeed(), name)
	// The namespaces of the examples do not exist here.
	obj.SetNamespace("default")
	Expect(k8sClient.Create(context.Background(), obj, client.DryRunAll,
		client.FieldValidation(metav1.FieldValidationStrict))).To(Succeed(), name)
}

var _ = Describe("Example manifests", func() {
	It("accepts every titled manifest of docs/operations/deploy-operator.md", func() {
		doc, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "operations", "deploy-operator.md"))
		Expect(err).NotTo(HaveOccurred())
		blocks := regexp.MustCompile("(?s)```yaml title=\"([^\"]+)\"\n(.*?)```").FindAllSubmatch(doc, -1)
		Expect(len(blocks)).To(BeNumerically(">=", 3))
		for _, block := range blocks {
			expectAccepted(string(block[1]), block[2])
		}
	})

	It("accepts every sample", func() {
		files, err := filepath.Glob(filepath.Join("..", "..", "config", "samples", "gvdb_*.yaml"))
		Expect(err).NotTo(HaveOccurred())
		Expect(files).NotTo(BeEmpty())
		for _, file := range files {
			manifest, err := os.ReadFile(file)
			Expect(err).NotTo(HaveOccurred())
			expectAccepted(file, manifest)
		}
	})
})
