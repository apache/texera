/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.texera.amber.operator.sklearn

import org.apache.texera.amber.operator.sklearn.training._

/** Test fixtures for the estimators shared by the classifier and training descriptors. */
private[sklearn] object SklearnModelCases {
  final case class Model[+T](create: () => T, name: String, importStatement: String)
  final case class Pair[+C, +T](classifier: Model[C], trainer: Model[T])
  private def pair[C <: SklearnClassifierOpDesc, T <: SklearnTrainingOpDesc](
      classifier: => C,
      trainer: => T,
      name: String,
      importStatement: String
  ): Pair[C, T] =
    Pair(
      Model(() => classifier, name, importStatement),
      Model(() => trainer, s"Training: $name", importStatement)
    )

  val adaptiveBoosting = pair(
    new SklearnAdaptiveBoostingOpDesc,
    new SklearnTrainingAdaptiveBoostingOpDesc,
    "Adaptive Boosting",
    "from sklearn.ensemble import AdaBoostClassifier"
  )
  val bagging = pair(
    new SklearnBaggingOpDesc,
    new SklearnTrainingBaggingOpDesc,
    "Bagging",
    "from sklearn.ensemble import BaggingClassifier"
  )
  val bernoulliNaiveBayes = pair(
    new SklearnBernoulliNaiveBayesOpDesc,
    new SklearnTrainingBernoulliNaiveBayesOpDesc,
    "Bernoulli Naive Bayes",
    "from sklearn.naive_bayes import BernoulliNB"
  )
  val complementNaiveBayes = pair(
    new SklearnComplementNaiveBayesOpDesc,
    new SklearnTrainingComplementNaiveBayesOpDesc,
    "Complement Naive Bayes",
    "from sklearn.naive_bayes import ComplementNB"
  )
  val dummyClassifier = pair(
    new SklearnDummyClassifierOpDesc,
    new SklearnTrainingDummyClassifierOpDesc,
    "Dummy Classifier",
    "from sklearn.dummy import DummyClassifier"
  )
  val decisionTree = pair(
    new SklearnDecisionTreeOpDesc,
    new SklearnTrainingDecisionTreeOpDesc,
    "Decision Tree",
    "from sklearn.tree import DecisionTreeClassifier"
  )
  val extraTree = pair(
    new SklearnExtraTreeOpDesc,
    new SklearnTrainingExtraTreeOpDesc,
    "Extra Tree",
    "from sklearn.tree import ExtraTreeClassifier"
  )
  val extraTrees = pair(
    new SklearnExtraTreesOpDesc,
    new SklearnTrainingExtraTreesOpDesc,
    "Extra Trees",
    "from sklearn.ensemble import ExtraTreesClassifier"
  )
  val gaussianNaiveBayes = pair(
    new SklearnGaussianNaiveBayesOpDesc,
    new SklearnTrainingGaussianNaiveBayesOpDesc,
    "Gaussian Naive Bayes",
    "from sklearn.naive_bayes import GaussianNB"
  )
  val gradientBoosting = pair(
    new SklearnGradientBoostingOpDesc,
    new SklearnTrainingGradientBoostingOpDesc,
    "Gradient Boosting",
    "from sklearn.ensemble import GradientBoostingClassifier"
  )
  val knn = pair(
    new SklearnKNNOpDesc,
    new SklearnTrainingKNNOpDesc,
    "K-nearest Neighbors",
    "from sklearn.neighbors import KNeighborsClassifier"
  )
  val linearSVM = pair(
    new SklearnLinearSVMOpDesc,
    new SklearnTrainingLinearSVMOpDesc,
    "Linear Support Vector Machine",
    "from sklearn.svm import LinearSVC"
  )
  val logisticRegressionCV = pair(
    new SklearnLogisticRegressionCVOpDesc,
    new SklearnTrainingLogisticRegressionCVOpDesc,
    "Logistic Regression Cross Validation",
    "from sklearn.linear_model import LogisticRegressionCV"
  )
  val logisticRegression = pair(
    new SklearnLogisticRegressionOpDesc,
    new SklearnTrainingLogisticRegressionOpDesc,
    "Logistic Regression",
    "from sklearn.linear_model import LogisticRegression"
  )
  val multiLayerPerceptron = pair(
    new SklearnMultiLayerPerceptronOpDesc,
    new SklearnTrainingMultiLayerPerceptronOpDesc,
    "Multi-layer Perceptron",
    "from sklearn.neural_network import MLPClassifier"
  )
  val multinomialNaiveBayes = pair(
    new SklearnMultinomialNaiveBayesOpDesc,
    new SklearnTrainingMultinomialNaiveBayesOpDesc,
    "Multinomial Naive Bayes",
    "from sklearn.naive_bayes import MultinomialNB"
  )
  val nearestCentroid = pair(
    new SklearnNearestCentroidOpDesc,
    new SklearnTrainingNearestCentroidOpDesc,
    "Nearest Centroid",
    "from sklearn.neighbors import NearestCentroid"
  )
  val passiveAggressive = pair(
    new SklearnPassiveAggressiveOpDesc,
    new SklearnTrainingPassiveAggressiveOpDesc,
    "Passive Aggressive",
    "from sklearn.linear_model import PassiveAggressiveClassifier"
  )
  val perceptron = pair(
    new SklearnPerceptronOpDesc,
    new SklearnTrainingPerceptronOpDesc,
    "Linear Perceptron",
    "from sklearn.linear_model import Perceptron"
  )
  val probabilityCalibration = pair(
    new SklearnProbabilityCalibrationOpDesc,
    new SklearnTrainingProbabilityCalibrationOpDesc,
    "Probability Calibration",
    "from sklearn.calibration import CalibratedClassifierCV"
  )
  val randomForest = pair(
    new SklearnRandomForestOpDesc,
    new SklearnTrainingRandomForestOpDesc,
    "Random Forest",
    "from sklearn.ensemble import RandomForestClassifier"
  )
  val ridgeCV = pair(
    new SklearnRidgeCVOpDesc,
    new SklearnTrainingRidgeCVOpDesc,
    "Ridge Regression Cross Validation",
    "from sklearn.linear_model import RidgeClassifierCV"
  )
  val ridge = pair(
    new SklearnRidgeOpDesc,
    new SklearnTrainingRidgeOpDesc,
    "Ridge Regression",
    "from sklearn.linear_model import RidgeClassifier"
  )
  val sdg = pair(
    new SklearnSDGOpDesc,
    new SklearnTrainingSDGOpDesc,
    "Stochastic Gradient Descent",
    "from sklearn.linear_model import SGDClassifier"
  )
  val svm = pair(
    new SklearnSVMOpDesc,
    new SklearnTrainingSVMOpDesc,
    "Support Vector Machine",
    "from sklearn.svm import SVC"
  )

  val linearRegression = Model(
    () => new SklearnTrainingLinearRegressionOpDesc,
    "Training: Linear Regression",
    "from sklearn.linear_model import LinearRegression"
  )

  private val pairedModels: List[Pair[SklearnClassifierOpDesc, SklearnTrainingOpDesc]] =
    List(
      adaptiveBoosting,
      bagging,
      bernoulliNaiveBayes,
      complementNaiveBayes,
      dummyClassifier,
      decisionTree,
      extraTree,
      extraTrees,
      gaussianNaiveBayes,
      gradientBoosting,
      knn,
      linearSVM,
      logisticRegressionCV,
      logisticRegression,
      multiLayerPerceptron,
      multinomialNaiveBayes,
      nearestCentroid,
      passiveAggressive,
      perceptron,
      probabilityCalibration,
      randomForest,
      ridgeCV,
      ridge,
      sdg,
      svm
    )

  val classifiers = pairedModels.map(_.classifier)
  val trainers = pairedModels.map(_.trainer) :+ linearRegression
}
